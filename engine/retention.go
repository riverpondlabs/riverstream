package engine

import (
	"context"
	"math"
	"time"

	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

// compactBatchRecords is how many surviving records a compaction puts in one
// batch at most.
const compactBatchRecords = 1000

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
	if err := e.SweepRetention(ctx); err != nil && ctx.Err() == nil {
		e.log.Warn("retention sweep failed", "err", err)
	}
}

// SweepRetention runs one pass of maintenance over every stream, as
// RunMaintenance does on every interval. It stops at the first stream it
// cannot read, after cleaning the streams before it.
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
			ref := store.PartitionRef{Stream: stream.Name, Partition: p}
			if err := e.cleanPartition(ctx, ref, s, now); err != nil && ctx.Err() == nil {
				e.log.Warn("could not clean a partition", "stream", stream.Name, "partition", p, "err", err)
			}
		}
	}
	return ctx.Err()
}

// cleanPartition applies a stream's retention to one of its partitions.
func (e *Engine) cleanPartition(ctx context.Context, ref store.PartitionRef, s streamSettings, now time.Time) error {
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
func (e *Engine) expireByTime(ctx context.Context, ref store.PartitionRef, retention time.Duration, now time.Time) error {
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
// size.
func (e *Engine) expireBySize(ctx context.Context, ref store.PartitionRef, limit int64) error {
	w, err := e.store.Watermarks(ctx, ref)
	if err != nil || w.SizeBytes <= limit || w.LogEndOffset == w.LogStartOffset {
		return err
	}
	// The newest batches are kept until the next one would not fit.
	data, err := e.store.Read(ctx, ref, w.LogStartOffset, store.ReadLimit{MaxBytes: math.MaxInt32, MinOneBatch: true})
	if err != nil {
		return err
	}
	start := w.LogEndOffset
	var kept int64
	for i := len(data.Batches) - 1; i >= 0; i-- {
		size := int64(data.Batches[i].Size())
		if kept+size > limit {
			break
		}
		kept += size
		start = data.Batches[i].BaseOffset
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
func (e *Engine) compact(ctx context.Context, ref store.PartitionRef) error {
	w, err := e.store.Watermarks(ctx, ref)
	if err != nil {
		return err
	}
	// The active batch is never cleaned, so a log of one batch is done.
	if w.LogEndOffset-w.LogStartOffset < 2 {
		return nil
	}
	data, err := e.store.Read(ctx, ref, w.LogStartOffset, store.ReadLimit{MaxBytes: math.MaxInt32, MinOneBatch: true})
	if err != nil {
		return err
	}
	if len(data.Batches) < 2 {
		return nil
	}
	records, err := allRecords(data.Batches)
	if err != nil {
		return err
	}

	// The offset of each key's latest record, the active batch's records
	// included: a record before the active batch survives only if it is
	// the latest.
	latest := make(map[string]int64)
	for _, r := range records {
		if r.Key != nil {
			latest[string(r.Key)] = r.Offset
		}
	}
	active := data.Batches[len(data.Batches)-1].BaseOffset
	var kept []record.Record
	for _, r := range records {
		if r.Offset >= active {
			break
		}
		if r.Key == nil || latest[string(r.Key)] == r.Offset {
			kept = append(kept, r)
		}
	}
	if len(kept) == 0 {
		// Nothing before the active batch is worth keeping.
		return e.store.Replace(ctx, ref, w.LogStartOffset, active, nil)
	}
	if len(kept) == countBefore(records, active) {
		// Everything survives, so there is nothing to rewrite.
		return nil
	}
	return e.store.Replace(ctx, ref, w.LogStartOffset, active, rebuild(kept))
}

// allRecords reads the records of every batch, in order.
func allRecords(batches []*record.Batch) ([]record.Record, error) {
	var records []record.Record
	for _, b := range batches {
		rs, err := b.Records()
		if err != nil {
			return nil, decodeError(err)
		}
		records = append(records, rs...)
	}
	return records, nil
}

// countBefore is how many of the records lie before an offset.
func countBefore(records []record.Record, offset int64) int {
	for i, r := range records {
		if r.Offset >= offset {
			return i
		}
	}
	return len(records)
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
