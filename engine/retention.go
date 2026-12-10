package engine

import (
	"context"
	stderrors "errors"
	"sync"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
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
	// A read that still has records to give keeps them where they are. The
	// partition is held for writing from the question to the truncation, so
	// that a read registering its hold meanwhile either is seen here or
	// waits and plans over the log as the truncation leaves it.
	release := e.logLocks.write(ref)
	defer release()
	if start, err = e.keptFrom(ctx, ref, start); err != nil {
		return err
	}
	if start <= w.LogStartOffset {
		return nil
	}
	_, err = e.store.Truncate(ctx, ref, start)
	return err
}

// keptFrom is where a partition's log may be made to start, or compacted up
// to, at the most: from, unless a read still has records to give from before
// it. A read's records are kept whole from where the batch it is at starts: a
// cut inside the batch would make the read's answer other than it was worked
// out to be.
func (e *Engine) keptFrom(ctx context.Context, ref domain.PartitionRef, from int64) (int64, error) {
	held, ok := e.fetches.lowest(ref)
	if !ok || from < held {
		return from, nil
	}
	extents, err := e.store.Extents(ctx, ref, held, 1)
	if stderrors.Is(err, errors.OffsetOutOfRange) {
		// Nothing is at the offset any more, as after a deletion took
		// the records a read was to give: there is nothing to keep.
		return from, nil
	}
	if err != nil {
		return 0, err
	}
	if len(extents) == 0 {
		return from, nil
	}
	return min(from, extents[0].First), nil
}

// expireBySize removes the oldest records until what is left fits in the
// size. The log is walked back from its end, a window of batches at a time,
// until the batches kept fill the size. The walk looks at where each batch
// reaches and how large it is: it reads no record, and goes no further back
// than what is kept, however long the log is.
func (e *Engine) expireBySize(ctx context.Context, ref domain.PartitionRef, limit int64) error {
	w, err := e.store.Watermarks(ctx, ref)
	if err != nil || w.SizeBytes <= limit || w.LogEndOffset == w.LogStartOffset {
		return err
	}
	// The newest batches are kept until the next one would not fit, found
	// by walking the batches back from the end once their sizes are known.
	// The oldest kept batch is where the log is to start, and everything
	// before it goes.
	var extents []domain.BatchExtent
	start, kept, batches := w.LogEndOffset, int64(0), 0
walk:
	for offset := w.LogEndOffset; offset > w.LogStartOffset; {
		extents, err = e.store.ExtentsBefore(ctx, ref, offset, extentWindow)
		if err != nil {
			return err
		}
		if len(extents) == 0 {
			break
		}
		for _, x := range extents {
			// The newest batch is the active one: a retention limit
			// smaller than it does not remove it, as a Kafka broker
			// keeps its active segment. The log then exceeds the
			// limit until newer batches push it out.
			if batches > 0 && kept+int64(x.Size) > limit {
				break walk
			}
			kept, start, batches, offset = kept+int64(x.Size), x.First, batches+1, x.First
		}
	}
	if batches == 0 {
		return nil
	}
	// A read that still has records to give keeps them where they are. The
	// partition is held for writing from the question to the truncation, as
	// it is for retention by time.
	release := e.logLocks.write(ref)
	defer release()
	if start, err = e.keptFrom(ctx, ref, start); err != nil {
		return err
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
	// A pass reads the whole partition, twice, and one that finds nothing
	// to do is all cost. A partition is read again once it has taken as
	// many records as compaction last left it.
	if !e.compacted.due(ref, w) {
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
		e.compacted.left(ref, w)
		return nil
	}
	// A read that still has records to give from before the active batch
	// keeps them as they are. The pass ends at the batch the read is at,
	// and what lies from there is a later pass's, once the read is done: a
	// pass a read cut short is not left as done.
	end := active
	if active, err = e.keptFrom(ctx, ref, active); err != nil {
		return err
	}
	if active <= w.LogStartOffset {
		return nil
	}
	completed, err := e.rewriteBefore(ctx, ref, w, active, latest)
	if err != nil {
		return err
	}
	if active == end && completed {
		e.compacted.left(ref, w)
	}
	return nil
}

// rewriteBefore is compaction's second pass: what lies before the active
// batch is rewritten, a window of batches at a time. The survivors of a
// window are packed together, as they were when the whole log was rewritten
// at once, so that many small batches of a few surviving records each become
// a few large ones. A window where every record survives is left as it is.
// latest is where each key's latest record is.
//
// A read that has to give records from the window keeps the window as it is.
// The window's question where the lowest hold is and its rewrite are taken
// under the partition's lock for writing, so that a read planning meanwhile
// either is seen or plans over the window as the rewrite leaves it. A pass
// stopped by a read reports false, so that it is not left as done: the next
// pass rewrites from where this one stopped. A window is not cut in two for a
// read, as a read's records are kept whole from the batch it is at.
func (e *Engine) rewriteBefore(ctx context.Context, ref domain.PartitionRef, w domain.Watermarks, active int64, latest map[string]int64) (bool, error) {
	offset := w.LogStartOffset
	for offset < active {
		data, err := e.store.Read(ctx, ref, offset, domain.ReadLimit{MaxBytes: compactReadBytes, MinOneBatch: true})
		if err != nil {
			return false, err
		}
		if len(data.Batches) == 0 {
			return true, nil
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
				return true, nil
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
				return false, err
			}
			before += int(b.LastOffset()-b.BaseOffset()) + 1
			kept = append(kept, surviving...)
		}
		if len(kept) == before {
			// Everything in the window survives: it stays.
			offset = windowEnd
			continue
		}
		release := e.logLocks.write(ref)
		bound, err := e.keptFrom(ctx, ref, windowEnd)
		if err != nil {
			release()
			return false, err
		}
		if bound < windowEnd {
			// A read has records to give from the window: it stays
			// whole, and the pass stops here.
			release()
			return false, nil
		}
		err = e.store.Replace(ctx, ref, offset, windowEnd, rebuild(kept))
		release()
		if err != nil {
			return false, err
		}
		offset = windowEnd
	}
	return true, nil
}

// minCompactable is how much of a compacted partition must be records no
// pass has compacted, as one part in so many of the log, before a pass
// compacts it again. It is Kafka's min.cleanable.dirty.ratio, a half.
const minCompactable = 2

// compactionMarks is where compaction last left each partition it has
// compacted: the log end offset at the time.
type compactionMarks struct {
	mu   sync.Mutex
	last map[domain.PartitionRef]int64
}

// due reports whether the partition has taken enough records since compaction
// last left it to be compacted again. A partition compaction has never seen
// is due, and so is one whose log ends before where it was left, which is a
// partition made anew under the same name.
func (m *compactionMarks) due(ref domain.PartitionRef, w domain.Watermarks) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	last, seen := m.last[ref]
	return !seen || last > w.LogEndOffset || (w.LogEndOffset-last)*minCompactable >= w.LogEndOffset-w.LogStartOffset
}

// left notes that compaction has left the partition as its log is.
func (m *compactionMarks) left(ref domain.PartitionRef, w domain.Watermarks) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.last == nil {
		m.last = map[domain.PartitionRef]int64{}
	}
	m.last[ref] = w.LogEndOffset
}

// forgetStream forgets the partitions of a stream, which is no more or is
// about to be made anew.
func (m *compactionMarks) forgetStream(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for ref := range m.last {
		if ref.Stream == name {
			delete(m.last, ref)
		}
	}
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
