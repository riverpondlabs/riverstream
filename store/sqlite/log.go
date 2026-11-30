package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"
	"github.com/riverpondlabs/riverstream/domain"
	"strings"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// Append appends batches to a partition.
func (b *Backend) Append(ctx context.Context, ref domain.PartitionRef, batches []*record.Batch) (domain.AppendResult, error) {
	return write(ctx, b, func(tx *sql.Tx) (domain.AppendResult, error) {
		p, err := partition(ctx, tx, ref)
		if err != nil {
			return domain.AppendResult{}, err
		}
		check, err := domain.CheckAppend(p.LogEndOffset, batches, func(producerID int64) (*domain.ProducerState, error) {
			return loadProducer(ctx, tx, p.streamID, ref.Partition, producerID)
		})
		if err != nil {
			return domain.AppendResult{}, err
		}
		result := check.Result(p.LogStartOffset)
		if check.Duplicate != nil {
			// Nothing is appended. The producers' states were only
			// read, so there is nothing to roll back.
			return result, errAbort
		}
		var added int64
		for _, batch := range check.Stored {
			if err := run(ctx, tx, `
				insert into batches (stream_id, partition, first_offset, last_offset, max_timestamp, size_bytes, data)
				values (?, ?, ?, ?, ?, ?, ?)`, p.streamID, ref.Partition, batch.BaseOffset(), batch.LastOffset(), batch.MaxTimestamp(), batch.Size(), batch.Bytes()); err != nil {
				return domain.AppendResult{}, err
			}
			added += int64(batch.Size())
		}
		for producerID, state := range check.States {
			if err := saveProducer(ctx, tx, p.streamID, ref.Partition, producerID, state); err != nil {
				return domain.AppendResult{}, err
			}
		}
		if err := run(ctx, tx, `
			update stream_partitions set log_end_offset = ?, size_bytes = size_bytes + ?
			where stream_id = ? and partition = ?`, check.Next, added, p.streamID, ref.Partition); err != nil {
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

// partitionAt finds a partition, and fails with errors.OffsetOutOfRange
// unless offset is where a read may start: in its log, the end included.
// It works on a transaction or on a pool.
func partitionAt(ctx context.Context, q rowQuerier, ref domain.PartitionRef, offset int64) (partitionRow, error) {
	p, err := partition(ctx, q, ref)
	if err != nil {
		return partitionRow{}, err
	}
	if offset < p.LogStartOffset || offset > p.LogEndOffset {
		return partitionRow{}, errors.New(errors.OffsetOutOfRange, "offset %d is outside the log, which runs from %d to %d", offset, p.LogStartOffset, p.LogEndOffset)
	}
	return p, nil
}

// firstBatchAt finds the first batch whose last offset is at or past an
// offset, by the index of last offsets. It completes a query's arguments:
// the stream, the partition and the offset.
const firstBatchAt = `
			select first_offset from batches
			where stream_id = ? and partition = ? and last_offset >= ?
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
		where stream_id = ? and partition = ? and first_offset >= (` + firstBatchAt + `)
		order by first_offset`

	// batchExtents is what a walk past the records reads: where each batch
	// reaches and how large it is.
	batchExtents = `
		select first_offset, last_offset, size_bytes
		from batches
		where stream_id = ? and partition = ? and first_offset >= (` + firstBatchAt + `)
		order by first_offset
		limit ?`

	// batchExtentsBefore walks back from an offset: the batches that end
	// before it, the newest first. The batch the offset falls inside does
	// not end before it.
	batchExtentsBefore = `
		select first_offset, last_offset, size_bytes
		from batches
		where stream_id = ? and partition = ? and first_offset < ? and last_offset < ?
		order by first_offset desc
		limit ?`
)

// Read returns whole batches from a partition.
func (b *Backend) Read(ctx context.Context, ref domain.PartitionRef, offset int64, limit domain.ReadLimit) (domain.PartitionData, error) {
	return read(ctx, b, func(tx *sql.Tx) (domain.PartitionData, error) {
		p, err := partitionAt(ctx, tx, ref, offset)
		if err != nil {
			return domain.PartitionData{}, err
		}
		data := domain.PartitionData{Watermarks: p.Watermarks}
		if offset == p.LogEndOffset {
			return data, nil
		}
		// The batch that holds the offset is returned whole; a reader
		// drops the records below the offset itself.
		rows, err := tx.QueryContext(ctx, readBatches, p.streamID, ref.Partition, p.streamID, ref.Partition, offset)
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
	return read(ctx, b, func(tx *sql.Tx) ([]domain.BatchExtent, error) {
		p, err := partitionAt(ctx, tx, ref, offset)
		if err != nil {
			return nil, err
		}
		return extentsFrom(ctx, tx, p.streamID, ref.Partition, offset, limit)
	})
}

// extentsFrom returns the extents of at most limit batches from the first one
// at or after from, in offset order. It reads where each batch reaches and how
// large it is, and no record: the walk is along the primary key, past the
// records. The first batch is sought as a read seeks it.
func extentsFrom(ctx context.Context, q rowsQuerier, streamID int64, partition int32, from int64, limit int) ([]domain.BatchExtent, error) {
	rows, err := q.QueryContext(ctx, batchExtents, streamID, partition, streamID, partition, from, limit)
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
	return read(ctx, b, func(tx *sql.Tx) ([]domain.BatchExtent, error) {
		p, err := partitionAt(ctx, tx, ref, offset)
		if err != nil {
			return nil, err
		}
		// The batches are walked back from the offset along the primary
		// key. The one that straddles the offset does not end before it,
		// and is left out.
		rows, err := tx.QueryContext(ctx, batchExtentsBefore, p.streamID, ref.Partition, offset, offset, limit)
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
	return read(ctx, b, func(tx *sql.Tx) (domain.Watermarks, error) {
		p, err := partition(ctx, tx, ref)
		return p.Watermarks, err
	})
}

// WatermarksMany returns the watermarks of each partition named, in one read
// transaction and one query at a time.
func (b *Backend) WatermarksMany(ctx context.Context, refs []domain.PartitionRef) ([]domain.PartitionWatermark, error) {
	if len(refs) == 0 {
		return []domain.PartitionWatermark{}, nil
	}
	return read(ctx, b, func(tx *sql.Tx) ([]domain.PartitionWatermark, error) {
		out := make([]domain.PartitionWatermark, len(refs))
		for i, ref := range refs {
			out[i].Ref = ref
		}
		byRef := make(map[domain.PartitionRef][]int, len(refs))
		for i, ref := range refs {
			byRef[ref] = append(byRef[ref], i)
		}
		for start := 0; start < len(refs); start += 400 {
			end := min(start+400, len(refs))
			var values strings.Builder
			args := make([]any, 0, 2*(end-start))
			for i, ref := range refs[start:end] {
				if i > 0 {
					values.WriteString(",")
				}
				values.WriteString("(?,?)")
				args = append(args, ref.Stream, ref.Partition)
			}
			rows, err := tx.QueryContext(ctx, `
				with wanted(name, partition) as (values `+values.String()+`)
				select w.name, w.partition, s.name,
				       p.log_start_offset, p.log_end_offset, p.size_bytes
				from wanted w
				left join streams s on s.name = w.name
				left join stream_partitions p
				       on p.stream_id = s.seq and p.partition = w.partition`, args...)
			if err != nil {
				return nil, wrap(err)
			}
			for rows.Next() {
				var name string
				var number int32
				var streamName sql.NullString
				var startOffset, endOffset, size sql.NullInt64
				if err := rows.Scan(&name, &number, &streamName, &startOffset, &endOffset, &size); err != nil {
					_ = rows.Close()
					return nil, wrap(err)
				}
				ref := domain.PartitionRef{Stream: name, Partition: number}
				for _, i := range byRef[ref] {
					switch {
					case !streamName.Valid:
						out[i].Err = errors.New(errors.UnknownStream, "stream %q", name)
					case !startOffset.Valid:
						out[i].Err = errors.New(errors.UnknownPartition, "partition %d of stream %q", number, name)
					default:
						out[i].Watermarks = domain.Watermarks{
							LogStartOffset: startOffset.Int64,
							LogEndOffset:   endOffset.Int64,
							SizeBytes:      size.Int64,
						}
					}
				}
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return nil, wrap(err)
			}
			_ = rows.Close()
		}
		return out, nil
	})
}

// offsetFound is a record that was looked up, if there is one.
type offsetFound struct {
	offset int64
	at     int64
	found  bool
}

// OffsetForTimestamp returns the first record at or after a timestamp.
func (b *Backend) OffsetForTimestamp(ctx context.Context, ref domain.PartitionRef, timestamp int64) (int64, int64, bool, error) {
	found, err := read(ctx, b, func(tx *sql.Tx) (offsetFound, error) {
		p, err := partition(ctx, tx, ref)
		if err != nil {
			return offsetFound{}, err
		}
		// Batches do not have to run forward in time, so they are
		// scanned in offset order for the first that can hold the
		// record, and each is read for the record itself.
		rows, err := tx.QueryContext(ctx, `
			select first_offset, data
			from batches
			where stream_id = ? and partition = ? and max_timestamp >= ?
			order by first_offset`, p.streamID, ref.Partition, timestamp)
		if err != nil {
			return offsetFound{}, wrap(err)
		}
		defer closeRows(rows)
		for rows.Next() {
			var first int64
			var raw []byte
			if err := rows.Scan(&first, &raw); err != nil {
				return offsetFound{}, wrap(err)
			}
			records, err := recordsOf(raw, first)
			if err != nil {
				return offsetFound{}, err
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
	latest, err := read(ctx, b, func(tx *sql.Tx) (latestRecord, error) {
		p, err := partition(ctx, tx, ref)
		if err != nil {
			return latestRecord{}, err
		}
		// The batch with the latest timestamp, the earliest of those
		// that tie, holds the first record with it.
		var first, top int64
		var raw []byte
		err = tx.QueryRowContext(ctx, `
			select first_offset, max_timestamp, data
			from batches
			where stream_id = ? and partition = ?
			order by max_timestamp desc, first_offset
			limit 1`, p.streamID, ref.Partition).Scan(&first, &top, &raw)
		if stderrors.Is(err, sql.ErrNoRows) {
			return latestRecord{}, nil
		}
		if err != nil {
			return latestRecord{}, wrap(err)
		}
		records, err := recordsOf(raw, first)
		if err != nil {
			return latestRecord{}, err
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

// Truncate removes the records below an offset.
func (b *Backend) Truncate(ctx context.Context, ref domain.PartitionRef, newLogStart int64) (domain.Watermarks, error) {
	return write(ctx, b, func(tx *sql.Tx) (domain.Watermarks, error) {
		p, err := partition(ctx, tx, ref)
		if err != nil {
			return domain.Watermarks{}, err
		}
		if newLogStart < 0 || newLogStart > p.LogEndOffset {
			return domain.Watermarks{}, errors.New(errors.OffsetOutOfRange, "log start offset %d is outside the log, which ends at %d", newLogStart, p.LogEndOffset)
		}
		removed, err := deleteBatches(ctx, tx, p.streamID, ref.Partition, `last_offset < ?`, newLogStart)
		if err != nil {
			return domain.Watermarks{}, err
		}
		// The cut may fall inside the first batch after it, which is then
		// kept from where the log starts, so that no batch holds a record
		// below it.
		cut, err := cutBatch(ctx, tx, p.streamID, ref.Partition, newLogStart)
		if err != nil {
			return domain.Watermarks{}, err
		}
		removed += cut
		// The idempotent producers whose every batch is gone are
		// forgotten with them.
		if err := run(ctx, tx, `delete from producers where stream_id = ? and partition = ? and latest_offset < ?`, p.streamID, ref.Partition, newLogStart); err != nil {
			return domain.Watermarks{}, err
		}
		start := max(p.LogStartOffset, newLogStart)
		if err := run(ctx, tx, `
			update stream_partitions set log_start_offset = ?, size_bytes = size_bytes - ?
			where stream_id = ? and partition = ?`, start, removed, p.streamID, ref.Partition); err != nil {
			return domain.Watermarks{}, err
		}
		return domain.Watermarks{LogStartOffset: start, LogEndOffset: p.LogEndOffset, SizeBytes: p.SizeBytes - removed}, nil
	})
}

// cutBatch keeps the part of the batch that straddles offset from the offset
// on, when there is one, and returns how many bytes that took from the log.
func cutBatch(ctx context.Context, tx *sql.Tx, streamID int64, partition int32, offset int64) (int64, error) {
	var data []byte
	var first int64
	err := tx.QueryRowContext(ctx, `
		select first_offset, data
		from batches
		where stream_id = ? and partition = ? and first_offset < ? and last_offset >= ?`,
		streamID, partition, offset, offset).Scan(&first, &data)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return 0, nil
	case err != nil:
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
		where stream_id = ? and partition = ? and first_offset = ?`,
		rest.BaseOffset(), rest.MaxTimestamp(), rest.Size(), rest.Bytes(), streamID, partition, first); err != nil {
		return 0, err
	}
	return int64(batch.Size() - rest.Size()), nil
}

// Replace swaps a range of batches for others.
func (b *Backend) Replace(ctx context.Context, ref domain.PartitionRef, from, to int64, batches []*record.Batch) error {
	return update(ctx, b, func(tx *sql.Tx) error {
		p, err := partition(ctx, tx, ref)
		if err != nil {
			return err
		}
		if from < p.LogStartOffset || from >= to || to > p.LogEndOffset {
			return errors.New(errors.InvalidArgument, "range [%d, %d) is not inside the log [%d, %d)", from, to, p.LogStartOffset, p.LogEndOffset)
		}
		// A batch that straddles an end of the range cannot be swapped
		// whole.
		var straddling int
		err = tx.QueryRowContext(ctx, `
			select count(*)
			from batches
			where stream_id = ? and partition = ?
			  and first_offset < ? and last_offset >= ?
			  and (first_offset < ? or last_offset >= ?)`, p.streamID, ref.Partition, to, from, from, to).Scan(&straddling)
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

		removed, err := deleteBatches(ctx, tx, p.streamID, ref.Partition, `first_offset >= ? and first_offset < ?`, from, to)
		if err != nil {
			return err
		}
		var added int64
		for _, batch := range batches {
			if err := run(ctx, tx, `
				insert into batches (stream_id, partition, first_offset, last_offset, max_timestamp, size_bytes, data)
				values (?, ?, ?, ?, ?, ?, ?)`, p.streamID, ref.Partition, batch.BaseOffset(), batch.LastOffset(), batch.MaxTimestamp(), batch.Size(), batch.Bytes()); err != nil {
				return err
			}
			added += int64(batch.Size())
		}
		// The idempotent producer state of a batch that was replaced is
		// forgotten with it.
		if err := run(ctx, tx, `delete from producers where stream_id = ? and partition = ? and latest_offset >= ? and latest_offset < ?`, p.streamID, ref.Partition, from, to); err != nil {
			return err
		}
		start := p.LogStartOffset
		if from == p.LogStartOffset {
			start = to
			if len(batches) > 0 {
				start = batches[0].BaseOffset()
			}
		}
		return run(ctx, tx, `
			update stream_partitions set log_start_offset = ?, size_bytes = size_bytes + ?
			where stream_id = ? and partition = ?`, start, added-removed, p.streamID, ref.Partition)
	})
}

// deleteBatches deletes the batches of a partition that match where, with
// the args, and returns their encoded size.
func deleteBatches(ctx context.Context, tx *sql.Tx, streamID int64, partition int32, where string, args ...any) (int64, error) {
	from := append([]any{streamID, partition}, args...)
	var size int64
	err := tx.QueryRowContext(ctx, `
		select coalesce(sum(size_bytes), 0)
		from batches
		where stream_id = ? and partition = ? and `+where, from...).Scan(&size)
	if err != nil {
		return 0, wrap(err)
	}
	return size, run(ctx, tx, `delete from batches where stream_id = ? and partition = ? and `+where, from...)
}
