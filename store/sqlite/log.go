package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"
	"strings"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// Append appends batches to a partition.
func (b *Backend) Append(ctx context.Context, ref domain.PartitionRef, batches []*record.Batch) (domain.AppendResult, error) {
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return domain.AppendResult{}, err
	}
	defer done()
	return write(ctx, db, func(tx *sql.Tx) (domain.AppendResult, error) {
		w, err := partition(ctx, tx, ref)
		if err != nil {
			return domain.AppendResult{}, err
		}
		check, err := domain.CheckAppend(w.LogEndOffset, batches, func(producerID int64) (*domain.ProducerState, error) {
			return loadProducer(ctx, tx, ref.Partition, producerID)
		})
		if err != nil {
			return domain.AppendResult{}, err
		}
		result := check.Result(w.LogStartOffset)
		if check.Duplicate != nil {
			// Nothing is appended. The producers' states were only
			// read, so there is nothing to roll back.
			return result, errAbort
		}
		var added int64
		for _, batch := range check.Stored {
			if err := run(ctx, tx, `
				insert into batches (partition, first_offset, last_offset, max_timestamp, size_bytes, data)
				values (?, ?, ?, ?, ?, ?)`, ref.Partition, batch.BaseOffset(), batch.LastOffset(), batch.MaxTimestamp(), batch.Size(), batch.Bytes()); err != nil {
				return domain.AppendResult{}, err
			}
			added += int64(batch.Size())
		}
		for producerID, state := range check.States {
			if err := saveProducer(ctx, tx, ref.Partition, producerID, state); err != nil {
				return domain.AppendResult{}, err
			}
		}
		if err := run(ctx, tx, `
			update stream_partitions set log_end_offset = ?, size_bytes = size_bytes + ?
			where partition = ?`, check.Next, added, ref.Partition); err != nil {
			return domain.AppendResult{}, err
		}
		return result, nil
	})
}

// parseStored reads the batch stored at an offset. A batch that cannot be
// read back is corrupt storage, not a backend that is unavailable.
func parseStored(raw []byte, first int64) (*record.Batch, error) {
	batch, err := record.Parse(raw)
	if err != nil {
		return nil, errors.Wrapf(err, errors.CorruptRecord, "the batch stored at offset %d", first)
	}
	return batch, nil
}

// storedBatch reads the batch stored at an offset, which the index says runs
// up to last.
func storedBatch(raw []byte, first, last int64) (*record.Batch, error) {
	batch, err := parseStored(raw, first)
	if err != nil {
		return nil, err
	}
	if batch.BaseOffset() != first || batch.LastOffset() != last {
		return nil, errors.New(errors.CorruptRecord, "the batch stored at offset %d says it ends at %d, where the index says %d", first, batch.LastOffset(), last)
	}
	return batch, nil
}

// recordsOf reads the records of the batch stored at an offset.
func recordsOf(raw []byte, first int64) ([]record.Record, error) {
	batch, err := parseStored(raw, first)
	if err != nil {
		return nil, err
	}
	records, err := batch.Records()
	if err != nil {
		return nil, errors.Wrapf(err, errors.CorruptRecord, "the records of the batch stored at offset %d", first)
	}
	return records, nil
}

// partition reads a partition's watermarks from its stream's file. The stream
// was found in the catalog; a partition with no row in the file is none of
// the stream's. It works on a transaction or on a pool.
func partition(ctx context.Context, q rowQuerier, ref domain.PartitionRef) (domain.Watermarks, error) {
	var w domain.Watermarks
	err := q.QueryRowContext(ctx, `
		select log_start_offset, log_end_offset, size_bytes
		from stream_partitions
		where partition = ?`, ref.Partition).Scan(&w.LogStartOffset, &w.LogEndOffset, &w.SizeBytes)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return w, errors.New(errors.UnknownPartition, "partition %d of stream %q", ref.Partition, ref.Stream)
	case err != nil:
		return w, wrap(err)
	}
	return w, nil
}

// partitionAt finds a partition, and fails with errors.OffsetOutOfRange
// unless offset is where a read may start: in its log, the end included.
func partitionAt(ctx context.Context, q rowQuerier, ref domain.PartitionRef, offset int64) (domain.Watermarks, error) {
	w, err := partition(ctx, q, ref)
	if err != nil {
		return w, err
	}
	if offset < w.LogStartOffset || offset > w.LogEndOffset {
		return w, errors.New(errors.OffsetOutOfRange, "offset %d is outside the log, which runs from %d to %d", offset, w.LogStartOffset, w.LogEndOffset)
	}
	return w, nil
}

// watermarks returns a partition's watermarks, read in a transaction of its
// own on the stream's file.
func watermarks(ctx context.Context, db *database, ref domain.PartitionRef) (domain.Watermarks, error) {
	return read(ctx, db, func(tx *sql.Tx) (domain.Watermarks, error) {
		return partition(ctx, tx, ref)
	})
}

// firstBatchAt finds the first batch whose last offset is at or past an
// offset, by the index of last offsets. It completes a query's arguments:
// the partition and the offset.
const firstBatchAt = `
			select first_offset from batches
			where partition = ? and last_offset >= ?
			order by last_offset limit 1`

// The queries that walk a partition's batches name where the walk starts and
// go on from there along the primary key, which is ordered by first offsets.
// Written as "last_offset >= ?" alone, a walk would look as simple and cost
// far more: the database has no statistics for the planner, which would then
// take the primary key and look at every batch of the partition before the
// one asked for. A test holds each query to its plan.
const (
	// readBatches is what a read walks, records included.
	readBatches = `
		select first_offset, last_offset, size_bytes, data
		from batches
		where partition = ? and first_offset >= (` + firstBatchAt + `)
		order by first_offset`

	// batchExtents is what a walk past the records reads: where each batch
	// reaches and how large it is.
	batchExtents = `
		select first_offset, last_offset, size_bytes
		from batches
		where partition = ? and first_offset >= (` + firstBatchAt + `)
		order by first_offset
		limit ?`

	// batchExtentsBefore walks back from an offset: the batches that end
	// before it, the newest first. The batch the offset falls inside does
	// not end before it.
	batchExtentsBefore = `
		select first_offset, last_offset, size_bytes
		from batches
		where partition = ? and first_offset < ? and last_offset < ?
		order by first_offset desc
		limit ?`

	// batchReaching is the first batch that reaches an offset, by the index
	// of last offsets: where a cut looks for the batch it may fall inside.
	batchReaching = `
		select first_offset, last_offset from batches
		where partition = ? and last_offset >= ?
		order by last_offset limit 1`

	// sumBatches is the encoded size of the batches that start in a range.
	sumBatches = `
		select coalesce(sum(size_bytes), 0)
		from batches
		where partition = ? and first_offset >= ? and first_offset < ?`

	// deleteBatchesQuery removes the batches that start in a range.
	deleteBatchesQuery = `delete from batches where partition = ? and first_offset >= ? and first_offset < ?`
)

// truncatePieceDone, when it is set, is called once each piece of a
// truncation is committed. It is for a test, which looks at the log between
// two pieces, and may end the call there.
var truncatePieceDone func()

// Read returns whole batches from a partition.
func (b *Backend) Read(ctx context.Context, ref domain.PartitionRef, offset int64, limit domain.ReadLimit) (domain.PartitionData, error) {
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return domain.PartitionData{}, err
	}
	defer done()
	return read(ctx, db, func(tx *sql.Tx) (domain.PartitionData, error) {
		w, err := partitionAt(ctx, tx, ref, offset)
		if err != nil {
			return domain.PartitionData{}, err
		}
		data := domain.PartitionData{Watermarks: w}
		if offset == w.LogEndOffset {
			return data, nil
		}
		// The batch that holds the offset is returned whole; a reader
		// drops the records below the offset itself.
		rows, err := tx.QueryContext(ctx, readBatches, ref.Partition, ref.Partition, offset)
		if err != nil {
			return domain.PartitionData{}, wrap(err)
		}
		defer closeRows(rows)
		size := 0
		for rows.Next() {
			var first, last, sizeBytes int64
			var raw []byte
			if err := rows.Scan(&first, &last, &sizeBytes, &raw); err != nil {
				return domain.PartitionData{}, wrap(err)
			}
			// A batch is returned whole or not at all. One that does
			// not fit is left for the next read, unless it is the first
			// and the limit asks for it regardless.
			if size+int(sizeBytes) > limit.MaxBytes && (len(data.Batches) > 0 || !limit.MinOneBatch) {
				return data, nil
			}
			batch, err := storedBatch(raw, first, last)
			if err != nil {
				return domain.PartitionData{}, err
			}
			data.Batches = append(data.Batches, batch)
			size += int(sizeBytes)
			if size >= limit.MaxBytes {
				return data, nil
			}
		}
		return data, wrap(rows.Err())
	})
}

// rowsQuerier is what a transaction and a pool have in common for a query
// that returns rows.
type rowsQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Extents returns the extents of the batches from an offset on.
func (b *Backend) Extents(ctx context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error) {
	if limit <= 0 {
		return nil, nil
	}
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return nil, err
	}
	defer done()
	return read(ctx, db, func(tx *sql.Tx) ([]domain.BatchExtent, error) {
		if _, err := partitionAt(ctx, tx, ref, offset); err != nil {
			return nil, err
		}
		return extentsFrom(ctx, tx, ref.Partition, offset, limit)
	})
}

// extentsFrom returns the extents of at most limit batches from the first one
// at or after from, in offset order. It reads where each batch reaches and how
// large it is, and no record: the walk is along the primary key, past the
// records. The first batch is sought as a read seeks it.
func extentsFrom(ctx context.Context, q rowsQuerier, partition int32, from int64, limit int) ([]domain.BatchExtent, error) {
	rows, err := q.QueryContext(ctx, batchExtents, partition, partition, from, limit)
	if err != nil {
		return nil, wrap(err)
	}
	defer closeRows(rows)
	var extents []domain.BatchExtent
	for rows.Next() {
		var x domain.BatchExtent
		if err := rows.Scan(&x.First, &x.Last, &x.Size); err != nil {
			return nil, wrap(err)
		}
		extents = append(extents, x)
	}
	return extents, wrap(rows.Err())
}

// ExtentsBefore returns the extents of the batches that end before an
// offset, the newest first.
func (b *Backend) ExtentsBefore(ctx context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error) {
	if limit <= 0 {
		return nil, nil
	}
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return nil, err
	}
	defer done()
	return read(ctx, db, func(tx *sql.Tx) ([]domain.BatchExtent, error) {
		if _, err := partitionAt(ctx, tx, ref, offset); err != nil {
			return nil, err
		}
		// The batches are walked back from the offset along the primary
		// key. The one that straddles the offset does not end before it,
		// and is left out.
		rows, err := tx.QueryContext(ctx, batchExtentsBefore, ref.Partition, offset, offset, limit)
		if err != nil {
			return nil, wrap(err)
		}
		defer closeRows(rows)
		var extents []domain.BatchExtent
		for rows.Next() {
			var x domain.BatchExtent
			if err := rows.Scan(&x.First, &x.Last, &x.Size); err != nil {
				return nil, wrap(err)
			}
			extents = append(extents, x)
		}
		return extents, wrap(rows.Err())
	})
}

// Watermarks returns a partition's watermarks.
func (b *Backend) Watermarks(ctx context.Context, ref domain.PartitionRef) (domain.Watermarks, error) {
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return domain.Watermarks{}, err
	}
	defer done()
	return watermarks(ctx, db, ref)
}

// WatermarksMany returns the watermarks of each partition named, in the order
// named. The streams are found in the catalog in one read, and each one's
// file is read in one query. A partition that is not there has its error in
// its place, and the others are still told of.
//
// The watermarks are each as of their own stream's read, and not of one
// moment for them all: a stream's log is a file of its own, and there is no
// reading several as one.
func (b *Backend) WatermarksMany(ctx context.Context, refs []domain.PartitionRef) ([]domain.PartitionWatermark, error) {
	if len(refs) == 0 {
		return []domain.PartitionWatermark{}, nil
	}
	var names []string
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if _, ok := seen[ref.Stream]; !ok {
			seen[ref.Stream] = struct{}{}
			names = append(names, ref.Stream)
		}
	}
	streams, err := b.streamsOf(ctx, names)
	if err != nil {
		return nil, err
	}
	out := make([]domain.PartitionWatermark, len(refs))
	// places are the places in the answer that wait on each stream.
	places := make(map[string][]int, len(names))
	for i, ref := range refs {
		out[i].Ref = ref
		s, ok := streams[ref.Stream]
		switch {
		case !ok:
			out[i].Err = errors.New(errors.UnknownStream, "stream %q", ref.Stream)
		case ref.Partition < 0 || ref.Partition >= s.partitions:
			out[i].Err = errors.New(errors.UnknownPartition, "partition %d of stream %q", ref.Partition, ref.Stream)
		default:
			places[ref.Stream] = append(places[ref.Stream], i)
		}
	}
	for _, name := range names {
		at := places[name]
		if len(at) == 0 {
			continue
		}
		// A look at many streams keeps none of them open by itself.
		db, done, err := b.logs.hold(ctx, streams[name], false)
		if err != nil {
			return nil, err
		}
		err = query(ctx, db, func(tx *sql.Tx) error {
			for start := 0; start < len(at); start += 400 {
				end := min(start+400, len(at))
				args := make([]any, 0, end-start)
				var wanted strings.Builder
				for j, i := range at[start:end] {
					if j > 0 {
						wanted.WriteString(",")
					}
					wanted.WriteString("?")
					args = append(args, refs[i].Partition)
				}
				rows, qerr := tx.QueryContext(ctx, `select partition, log_start_offset, log_end_offset, size_bytes
					from stream_partitions where partition in (`+wanted.String()+`)`, args...)
				if qerr != nil {
					return wrap(qerr)
				}
				found := make(map[int32]domain.Watermarks, end-start)
				for rows.Next() {
					var number int32
					var w domain.Watermarks
					if scanErr := rows.Scan(&number, &w.LogStartOffset, &w.LogEndOffset, &w.SizeBytes); scanErr != nil {
						_ = rows.Close()
						return wrap(scanErr)
					}
					found[number] = w
				}
				if rowsErr := rows.Err(); rowsErr != nil {
					_ = rows.Close()
					return wrap(rowsErr)
				}
				_ = rows.Close()
				for _, i := range at[start:end] {
					w, ok := found[refs[i].Partition]
					if !ok {
						// The stream has the partition, and its
						// file has no row for it.
						out[i].Err = errors.New(errors.UnknownPartition, "partition %d of stream %q", refs[i].Partition, name)
						continue
					}
					out[i].Watermarks = w
				}
			}
			return nil
		})
		done()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// offsetFound is a record that was looked up, if there is one.
type offsetFound struct {
	offset int64
	at     int64
	found  bool
}

// OffsetForTimestamp returns the first record at or after a timestamp.
func (b *Backend) OffsetForTimestamp(ctx context.Context, ref domain.PartitionRef, timestamp int64) (int64, int64, bool, error) {
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return 0, 0, false, err
	}
	defer done()
	found, err := read(ctx, db, func(tx *sql.Tx) (offsetFound, error) {
		if _, perr := partition(ctx, tx, ref); perr != nil {
			return offsetFound{}, perr
		}
		// Batches do not have to run forward in time, so they are
		// scanned in offset order for the first that can hold the
		// record, and each is read for the record itself.
		rows, qerr := tx.QueryContext(ctx, `
			select first_offset, data
			from batches
			where partition = ? and max_timestamp >= ?
			order by first_offset`, ref.Partition, timestamp)
		if qerr != nil {
			return offsetFound{}, wrap(qerr)
		}
		defer closeRows(rows)
		for rows.Next() {
			var first int64
			var raw []byte
			if scanErr := rows.Scan(&first, &raw); scanErr != nil {
				return offsetFound{}, wrap(scanErr)
			}
			records, rerr := recordsOf(raw, first)
			if rerr != nil {
				return offsetFound{}, rerr
			}
			for _, r := range records {
				if r.Timestamp >= timestamp {
					return offsetFound{offset: r.Offset, at: r.Timestamp, found: true}, nil
				}
			}
		}
		return offsetFound{}, wrap(rows.Err())
	})
	return found.offset, found.at, found.found, err
}

// latestRecord is the first record with a partition's latest timestamp, if
// the partition has records.
type latestRecord struct {
	offset    int64
	timestamp int64
	found     bool
}

// MaxTimestamp returns the first record with the partition's latest
// timestamp.
func (b *Backend) MaxTimestamp(ctx context.Context, ref domain.PartitionRef) (int64, int64, bool, error) {
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return 0, 0, false, err
	}
	defer done()
	latest, err := read(ctx, db, func(tx *sql.Tx) (latestRecord, error) {
		if _, perr := partition(ctx, tx, ref); perr != nil {
			return latestRecord{}, perr
		}
		// The batch with the latest timestamp, the earliest of those
		// that tie, holds the first record with it.
		var first, top int64
		var raw []byte
		qerr := tx.QueryRowContext(ctx, `
			select first_offset, max_timestamp, data
			from batches
			where partition = ?
			order by max_timestamp desc, first_offset
			limit 1`, ref.Partition).Scan(&first, &top, &raw)
		if stderrors.Is(qerr, sql.ErrNoRows) {
			return latestRecord{}, nil
		}
		if qerr != nil {
			return latestRecord{}, wrap(qerr)
		}
		records, rerr := recordsOf(raw, first)
		if rerr != nil {
			return latestRecord{}, rerr
		}
		for _, r := range records {
			if r.Timestamp == top {
				return latestRecord{offset: r.Offset, timestamp: top, found: true}, nil
			}
		}
		return latestRecord{}, errors.New(errors.Unavailable, "the batch stored at offset %d has no record at its latest timestamp %d", first, top)
	})
	return latest.offset, latest.timestamp, latest.found, err
}

// truncateBatches and truncateBytes bound what one piece of a truncation
// removes: at most so many batches, and never a batch that would take the
// piece past so many bytes. A piece holds the stream's one writer while it is
// found and removed, and these keep that short. They are variables so that a
// test can shrink a piece and exercise the seams between them.
var (
	truncateBatches       = 1000
	truncateBytes   int64 = 4 << 20
)

// Truncate removes the records below an offset.
//
// The whole batches go a piece at a time, each piece a transaction of its
// own, so that the stream's writer is held for a short time however much there
// is to go. Between the pieces the log is whole: it starts no higher than its
// lowest batch, and holds the size of what it holds. A call that ends early,
// by its context, has removed what its pieces took, and a later call with the
// same offset goes on from there.
//
// The stream's file is held for the whole call, so that every piece is done
// on the one file. A deletion meanwhile lets the call finish, and the file is
// removed after.
func (b *Backend) Truncate(ctx context.Context, ref domain.PartitionRef, newLogStart int64) (domain.Watermarks, error) {
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return domain.Watermarks{}, err
	}
	defer done()
	w, err := read(ctx, db, func(tx *sql.Tx) (domain.Watermarks, error) {
		cur, perr := partition(ctx, tx, ref)
		if perr != nil {
			return cur, perr
		}
		if newLogStart < 0 || newLogStart > cur.LogEndOffset {
			return cur, errors.New(errors.OffsetOutOfRange, "log start offset %d is outside the log, which ends at %d", newLogStart, cur.LogEndOffset)
		}
		return cur, nil
	})
	if err != nil {
		return domain.Watermarks{}, err
	}
	// start is the log start offset once the truncation is done.
	start := max(w.LogStartOffset, newLogStart)

	// The cut may fall inside a batch, which is then kept from where the
	// log starts, so that no batch holds a record below it. It is cut
	// first: from then on every batch that starts below the new log start
	// ends below it, and goes whole. When none does, this is the whole
	// truncation, and the log start is settled here.
	if err := update(ctx, db, func(tx *sql.Tx) error {
		cut, err := cutBatch(ctx, tx, ref.Partition, newLogStart)
		if err != nil {
			return err
		}
		// The idempotent producers whose every batch is gone are
		// forgotten with them.
		if err := run(ctx, tx, `delete from producers where partition = ? and latest_offset < ?`, ref.Partition, newLogStart); err != nil {
			return err
		}
		if w.LogStartOffset < newLogStart {
			return run(ctx, tx, `
				update stream_partitions set size_bytes = size_bytes - ?
				where partition = ?`, cut, ref.Partition)
		}
		return run(ctx, tx, `
			update stream_partitions set log_start_offset = max(log_start_offset, ?), size_bytes = size_bytes - ?
			where partition = ?`, start, cut, ref.Partition)
	}); err != nil {
		return domain.Watermarks{}, err
	}

	for from := w.LogStartOffset; from < newLogStart; {
		to, err := write(ctx, db, func(tx *sql.Tx) (int64, error) {
			return removePiece(ctx, tx, ref.Partition, from, newLogStart, start)
		})
		if err != nil {
			return domain.Watermarks{}, err
		}
		from = to
		if truncatePieceDone != nil {
			truncatePieceDone()
		}
	}
	return watermarks(ctx, db, ref)
}

// removePiece removes the next piece of the batches that start below limit,
// from from on, and returns where the piece ended: the offset of the first
// batch it leaves, or limit when it leaves none, which ends the truncation.
// A piece takes at most truncateBatches batches, and never a batch that would
// take it past truncateBytes; one takes a batch whatever its size. The log
// start moves to where the piece ends, or to start when it ends the
// truncation. It is called in a write transaction.
//
// The piece is found in the transaction that removes it. A compaction may
// run between two pieces and pack the records anew, into a batch that starts
// below the limit and ends above it: such a one is cut to start at the limit
// first, as the truncation's own cut was, so that what the piece removes
// ends below the limit whole.
func removePiece(ctx context.Context, tx *sql.Tx, partition int32, from, limit, start int64) (int64, error) {
	cut, err := cutBatch(ctx, tx, partition, limit)
	if err != nil {
		return 0, err
	}
	extents, err := extentsFrom(ctx, tx, partition, from, truncateBatches)
	if err != nil {
		return 0, err
	}
	// A window that is not full holds every batch there is from here on:
	// the rest goes, up to the limit.
	to, size := limit, int64(0)
	for i, x := range extents {
		if x.First >= limit || i > 0 && size >= truncateBytes {
			if x.First < limit {
				to = x.First
			}
			break
		}
		size += int64(x.Size)
		if i == truncateBatches-1 {
			// A full window may leave batches below the limit: the
			// next piece starts after this batch.
			to = x.Last + 1
		}
	}
	if err := run(ctx, tx, deleteBatchesQuery, partition, from, to); err != nil {
		return 0, err
	}
	if to == limit {
		to = start
	}
	return to, run(ctx, tx, `
		update stream_partitions set log_start_offset = max(log_start_offset, ?), size_bytes = size_bytes - ?
		where partition = ?`, to, size+cut, partition)
}

// cutBatch keeps the part of the batch that straddles offset from the offset
// on, when there is one, and returns how many bytes that took from the log.
// The batch is the first that reaches the offset, found by the index of last
// offsets; it straddles the offset when it starts before it.
func cutBatch(ctx context.Context, tx *sql.Tx, partition int32, offset int64) (int64, error) {
	var first, last int64
	err := tx.QueryRowContext(ctx, batchReaching, partition, offset).Scan(&first, &last)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return 0, nil
	case err != nil:
		return 0, wrap(err)
	case first >= offset:
		return 0, nil
	}
	var data []byte
	if err = tx.QueryRowContext(ctx, `select data from batches where partition = ? and first_offset = ?`, partition, first).Scan(&data); err != nil {
		return 0, wrap(err)
	}
	batch, err := record.Parse(data)
	if err != nil {
		return 0, errors.Wrap(err, errors.CorruptRecord)
	}
	rest, err := batch.From(offset)
	if err != nil {
		return 0, errors.Wrap(err, errors.CorruptRecord)
	}
	if err := run(ctx, tx, `
		update batches set first_offset = ?, max_timestamp = ?, size_bytes = ?, data = ?
		where partition = ? and first_offset = ?`,
		rest.BaseOffset(), rest.MaxTimestamp(), rest.Size(), rest.Bytes(), partition, first); err != nil {
		return 0, err
	}
	return int64(batch.Size() - rest.Size()), nil
}

// Replace swaps a range of batches for others.
func (b *Backend) Replace(ctx context.Context, ref domain.PartitionRef, from, to int64, batches []*record.Batch) error {
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		return err
	}
	defer done()
	return update(ctx, db, func(tx *sql.Tx) error {
		w, err := partition(ctx, tx, ref)
		if err != nil {
			return err
		}
		if from < w.LogStartOffset || from >= to || to > w.LogEndOffset {
			return errors.New(errors.InvalidArgument, "range [%d, %d) is not inside the log [%d, %d)", from, to, w.LogStartOffset, w.LogEndOffset)
		}
		// A batch that straddles an end of the range cannot be swapped
		// whole.
		var straddling int
		err = tx.QueryRowContext(ctx, `
			select count(*)
			from batches
			where partition = ?
			  and first_offset < ? and last_offset >= ?
			  and (first_offset < ? or last_offset >= ?)`, ref.Partition, to, from, from, to).Scan(&straddling)
		if err != nil {
			return wrap(err)
		}
		if straddling > 0 {
			return errors.New(errors.InvalidArgument, "a batch straddles the range [%d, %d)", from, to)
		}
		last := from - 1
		for _, batch := range batches {
			if batch.BaseOffset() <= last || batch.LastOffset() >= to {
				return errors.New(errors.InvalidArgument, "the batch at [%d, %d] does not fit in the range [%d, %d) after the batch that ends at %d", batch.BaseOffset(), batch.LastOffset(), from, to, last)
			}
			last = batch.LastOffset()
		}

		removed, err := deleteBatches(ctx, tx, ref.Partition, from, to)
		if err != nil {
			return err
		}
		var added int64
		for _, batch := range batches {
			if err := run(ctx, tx, `
				insert into batches (partition, first_offset, last_offset, max_timestamp, size_bytes, data)
				values (?, ?, ?, ?, ?, ?)`, ref.Partition, batch.BaseOffset(), batch.LastOffset(), batch.MaxTimestamp(), batch.Size(), batch.Bytes()); err != nil {
				return err
			}
			added += int64(batch.Size())
		}
		// The idempotent producer state of a batch that was replaced is
		// forgotten with it.
		if err := run(ctx, tx, `delete from producers where partition = ? and latest_offset >= ? and latest_offset < ?`, ref.Partition, from, to); err != nil {
			return err
		}
		start := w.LogStartOffset
		if from == w.LogStartOffset {
			start = to
			if len(batches) > 0 {
				start = batches[0].BaseOffset()
			}
		}
		return run(ctx, tx, `
			update stream_partitions set log_start_offset = ?, size_bytes = size_bytes + ?
			where partition = ?`, start, added-removed, ref.Partition)
	})
}

// deleteBatches deletes the batches that start at an offset from from, up to
// but not including to, and returns their encoded size. The range is walked
// along the primary key, which is ordered by first offsets: the sum and the
// delete each read the range once, and no record, only each batch's head.
func deleteBatches(ctx context.Context, tx *sql.Tx, partition int32, from, to int64) (int64, error) {
	var size int64
	err := tx.QueryRowContext(ctx, sumBatches, partition, from, to).Scan(&size)
	if err != nil {
		return 0, wrap(err)
	}
	return size, run(ctx, tx, deleteBatchesQuery, partition, from, to)
}
