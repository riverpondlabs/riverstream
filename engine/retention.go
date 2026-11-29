package engine

import (
	"context"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/record"
)

// compactBatchRecords is how many surviving records a compaction puts in one
// batch at most.
const compactBatchRecords = 1000

// compactReadBytes bounds how much of a log one compaction decodes at a
// time. A partition is read a window at a time, so that compacting a large
// log does not hold all of it in memory at once. It is a variable so that a
// test can shrink the window and exercise the seams between them.
var compactReadBytes = 8 << 20

// RunMaintenance removes records that have outlived their stream's retention
// and compacts compacted streams, every Config.MaintenanceInterval, until
// the context ends. It runs one pass first, so that a stream whose records
// expired while the broker was down is cleaned at start. A pass that fails is
// logged; the next pass runs all the same. RunMaintenance returns nil when
// the context ends.
func (e *Engine) RunMaintenance(ctx context.Context) error {
	e.sweep(ctx)
	ticker := time.NewTicker(e.cfg.MaintenanceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			e.sweep(ctx)
		}
	}
}

// sweep runs one pass of maintenance over every stream.
func (e *Engine) sweep(ctx context.Context) {
	err := e.SweepRetention(ctx)
	e.maintenanceRuns.Add(1)
	e.maintenanceLast.Store(time.Now().UnixNano())
	if err != nil {
		e.maintenanceFailures.Add(1)
		if ctx.Err() == nil {
			e.log.Warn("retention sweep failed", "err", err)
		}
	}
}

// SweepRetention runs one pass of maintenance over every stream, as
// RunMaintenance does on every interval. A stream it cannot read is logged
// and left for the next pass; the others are cleaned.
func (e *Engine) SweepRetention(ctx context.Context) error {
	streams, err := e.store.ListStreams(ctx, nil)
	if err != nil {
		return err
	}
	now := time.Now()
	for _, stream := range streams {
		s, err := e.settingsOf(ctx, stream.Name)
		if err != nil {
			// A stream whose settings cannot be read is left
			// alone, and is not worth stopping for.
			e.log.Warn("skipping a stream whose settings cannot be read", "stream", stream.Name, "err", err)
			continue
		}
		for p := int32(0); p < stream.Partitions; p++ {
			ref := domain.PartitionRef{Stream: stream.Name, Partition: p}
			if err := e.cleanPartition(ctx, ref, s, now); err != nil && ctx.Err() == nil {
				e.log.Warn("could not clean a partition", "stream", stream.Name, "partition", p, "err", err)
			}
		}
	}
	return ctx.Err()
}

// cleanPartition applies a stream's retention to one of its partitions.
func (e *Engine) cleanPartition(ctx context.Context, ref domain.PartitionRef, s streamSettings, now time.Time) error {
	if s.delete {
		if s.retention >= 0 {
			if err := e.expireByTime(ctx, ref, s.retention, now); err != nil {
				return err
			}
		}
		if s.retentionBytes >= 0 {
			if err := e.expireBySize(ctx, ref, s.retentionBytes); err != nil {
				return err
			}
		}
	}
	if s.compact {
		return e.compact(ctx, ref)
	}
	return nil
}

// expireByTime removes the records that are older than the retention.
func (e *Engine) expireByTime(ctx context.Context, ref domain.PartitionRef, retention time.Duration, now time.Time) error {
	w, err := e.store.Watermarks(ctx, ref)
	if err != nil || w.LogEndOffset == w.LogStartOffset {
		return err
	}
	// The first record that is young enough to keep. Everything before
	// it has expired; when there is no such record, everything has.
	cutoff := now.Add(-retention).UnixMilli()
	start, _, found, err := e.store.OffsetForTimestamp(ctx, ref, cutoff)
	if err != nil {
		return err
	}
	if !found {
		start = w.LogEndOffset
	}
	if start <= w.LogStartOffset {
		return nil
	}
	_, err = e.store.Truncate(ctx, ref, start)
	return err
}

// expireBySize removes the oldest records until what is left fits in the
// size. The log is read a window at a time, so that a large partition is
// not held in memory at once to find where its tail begins.
func (e *Engine) expireBySize(ctx context.Context, ref domain.PartitionRef, limit int64) error {
	w, err := e.store.Watermarks(ctx, ref)
	if err != nil || w.SizeBytes <= limit || w.LogEndOffset == w.LogStartOffset {
		return err
	}
	// What the whole log holds, and where each batch starts, read a
	// window at a time. The newest batches are kept until the next one
	// would not fit, which is found by walking the batches back from the
	// end once their sizes are known.
	var starts []int64
	var sizes []int64
	for offset := w.LogStartOffset; offset < w.LogEndOffset; {
		data, readErr := e.store.Read(ctx, ref, offset, domain.ReadLimit{MaxBytes: compactReadBytes, MinOneBatch: true})
		if readErr != nil {
			return readErr
		}
		if len(data.Batches) == 0 {
			break
		}
		for _, b := range data.Batches {
			starts = append(starts, b.BaseOffset())
			sizes = append(sizes, int64(b.Size()))
			offset = b.LastOffset() + 1
		}
	}
	start := w.LogEndOffset
	var kept int64
	for i := len(sizes) - 1; i >= 0; i-- {
		if kept+sizes[i] > limit {
			break
		}
		kept += sizes[i]
		start = starts[i]
	}
	// The newest batch is the active one: a retention limit smaller than it
	// does not remove it, as a Kafka broker keeps its active segment. The
	// log then exceeds the limit until newer batches push it out.
	if start == w.LogEndOffset && len(starts) > 0 {
		start = starts[len(starts)-1]
	}
	if start <= w.LogStartOffset {
		return nil
	}
	_, err = e.store.Truncate(ctx, ref, start)
	return err
}

// compact rewrites a compacted partition, keeping of each key only its
// latest record. The last batch is left as it is: records are still being
// appended after it, and it is the one whose keys may still change.
//
// The work is done in two passes over the log, a window of batches at a
// time, so that the whole of a large partition is never held in memory at
// once. The first pass finds where each key's latest record is; the second
// rewrites each batch that has a record to drop. What the passes hold is the
// keys of the partition, which is what the answer needs, and not its values.
func (e *Engine) compact(ctx context.Context, ref domain.PartitionRef) error {
	w, err := e.store.Watermarks(ctx, ref)
	if err != nil {
		return err
	}
	// The active batch is never cleaned, so a log of one batch is done.
	if w.LogEndOffset-w.LogStartOffset < 2 {
		return nil
	}

	// Pass one: where each key's latest record is, over the whole log. The
	// keys are copied, as the batch they were read in is let go with its
	// window.
	latest, active, err := e.latestKeys(ctx, ref, w)
	if err != nil {
		return err
	}
	if active <= w.LogStartOffset {
		// One batch holds the whole log, or nothing does: the active
		// batch is never cleaned.
		return nil
	}

	// Pass two: rewrite what lies before the active batch, a window of
	// batches at a time. The survivors of a window are packed together, as
	// they were when the whole log was rewritten at once, so that many
	// small batches of a few surviving records each become a few large
	// ones. A window where every record survives is left as it is.
	offset := w.LogStartOffset
	for offset < active {
		data, err := e.store.Read(ctx, ref, offset, domain.ReadLimit{MaxBytes: compactReadBytes, MinOneBatch: true})
		if err != nil {
			return err
		}
		if len(data.Batches) == 0 {
			return nil
		}
		// The window ends at the active batch at the latest: it is
		// never rewritten.
		batches := data.Batches
		if last := batches[len(batches)-1]; last.LastOffset()+1 > active {
			cut := 0
			for cut < len(batches) && batches[cut].BaseOffset() < active {
				cut++
			}
			if cut == 0 {
				// The window starts at the active batch: the
				// rest of the log is never cleaned.
				return nil
			}
			batches = batches[:cut]
		}
		windowEnd := batches[len(batches)-1].LastOffset() + 1
		// What survives the window, and whether all of it does.
		var kept []record.Record
		before := 0
		for _, b := range batches {
			surviving, err := e.surviving(b, latest)
			if err != nil {
				return err
			}
			before += int(b.LastOffset()-b.BaseOffset()) + 1
			kept = append(kept, surviving...)
		}
		if len(kept) == before {
			// Everything in the window survives: it stays.
			offset = windowEnd
			continue
		}
		if err := e.store.Replace(ctx, ref, offset, windowEnd, rebuild(kept)); err != nil {
			return err
		}
		offset = windowEnd
	}
	return nil
}

// surviving is the records of the batch that compact keeps: those with no
// key, and those that are the latest of theirs.
func (e *Engine) surviving(b *record.Batch, latest map[string]int64) ([]record.Record, error) {
	records, err := b.RecordsLimit(e.cfg.MaxDecodedBytes)
	if err != nil {
		return nil, decodeError(err)
	}
	kept := records[:0:0]
	for _, r := range records {
		if r.Key == nil || latest[string(r.Key)] == r.Offset {
			kept = append(kept, r)
		}
	}
	return kept, nil
}

// latestKeys reads the log a window at a time and returns, for every key,
// the offset of its latest record, and where the active batch starts.
func (e *Engine) latestKeys(ctx context.Context, ref domain.PartitionRef, w domain.Watermarks) (map[string]int64, int64, error) {
	latest := make(map[string]int64)
	active := w.LogEndOffset
	for offset := w.LogStartOffset; offset < w.LogEndOffset; {
		data, err := e.store.Read(ctx, ref, offset, domain.ReadLimit{MaxBytes: compactReadBytes, MinOneBatch: true})
		if err != nil {
			return nil, 0, err
		}
		if len(data.Batches) == 0 {
			break
		}
		for _, b := range data.Batches {
			active = b.BaseOffset()
			keys, err := b.KeyOffsets(e.cfg.MaxDecodedBytes)
			if err != nil {
				return nil, 0, decodeError(err)
			}
			for _, k := range keys {
				if k.Key != nil {
					// The key is copied: it names the batch's
					// decoded bytes, which go with the window.
					latest[string(k.Key)] = k.Offset
				}
			}
			offset = b.LastOffset() + 1
		}
	}
	return latest, active, nil
}

// rebuild packs surviving records into new batches that keep their offsets
// and timestamps. The records lose their producer: a compacted batch is the
// log's own, not a producer's, and is neither idempotent nor transactional.
func rebuild(records []record.Record) []*record.Batch {
	var batches []*record.Batch
	for len(records) > 0 {
		n := min(len(records), compactBatchRecords)
		chunk := records[:n]
		records = records[n:]
		builder := record.NewBuilder()
		base, first := chunk[0].Offset, chunk[0].Timestamp
		for _, r := range chunk {
			builder.Add(int32(r.Offset-base), r.Timestamp-first, r.Key, r.Value, r.Headers)
		}
		batch, err := builder.Build(base, first)
		if err != nil {
			// A builder with records does not fail.
			panic("engine: rebuilding a compacted batch: " + err.Error())
		}
		batches = append(batches, batch)
	}
	return batches
}
