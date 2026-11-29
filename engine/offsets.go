package engine

import (
	"context"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// Timestamps that ask a ListOffset for a position rather than a time.
const (
	// LatestOffset is the offset the partition's next record will take.
	LatestOffset int64 = -1
	// EarliestOffset is the partition's lowest offset still in its log.
	EarliestOffset int64 = -2
	// LatestTimestamp is the first record with the partition's latest
	// timestamp.
	LatestTimestamp int64 = -4
)

// ListOffset is a position to look up in a partition. A timestamp of zero or
// more asks for the first record at or after it. LatestOffset,
// EarliestOffset and LatestTimestamp ask for a position of the log.
type ListOffset struct {
	// Partition is the partition's number.
	Partition int32
	// Timestamp is the time to look up, or one of the positions.
	Timestamp int64
}

// ListOffsetResult is a position that was looked up.
type ListOffsetResult struct {
	// Partition is the partition's number.
	Partition int32
	// Offset is the offset that was asked for, or -1 when there is none:
	// no record is at or after the time asked.
	Offset int64
	// Timestamp is the timestamp of the record at the offset when the
	// position was asked for by time, and -1 otherwise.
	Timestamp int64
	// Err is why the position could not be looked up.
	Err error
}

// ListOffsets looks up a position in each partition asked for, in the order
// they were asked for.
func (e *Engine) ListOffsets(ctx context.Context, stream string, offsets []ListOffset) []ListOffsetResult {
	results := make([]ListOffsetResult, len(offsets))
	for i, o := range offsets {
		ref := domain.PartitionRef{Stream: stream, Partition: o.Partition}
		result := ListOffsetResult{Partition: o.Partition, Offset: -1, Timestamp: -1}
		switch {
		case o.Timestamp == LatestOffset, o.Timestamp == EarliestOffset:
			w, err := e.store.Watermarks(ctx, ref)
			if err != nil {
				result.Err = err
				break
			}
			result.Offset = w.LogEndOffset
			if o.Timestamp == EarliestOffset {
				result.Offset = w.LogStartOffset
			}
		case o.Timestamp == LatestTimestamp:
			offset, timestamp, found, err := e.store.MaxTimestamp(ctx, ref)
			if found {
				result.Offset, result.Timestamp = offset, timestamp
			}
			result.Err = err
		case o.Timestamp < 0:
			result.Err = errors.New(errors.InvalidArgument, "timestamp %d asks for a position this engine does not have", o.Timestamp)
		default:
			offset, at, found, err := e.store.OffsetForTimestamp(ctx, ref, o.Timestamp)
			if found {
				result.Offset, result.Timestamp = offset, at
			}
			result.Err = err
		}
		results[i] = result
	}
	return results
}

// DeleteRecordsPartition is a partition whose records below an offset are to
// be removed.
type DeleteRecordsPartition struct {
	// Partition is the partition's number.
	Partition int32
	// Offset is the first offset to keep. Every record below it is
	// removed, and it becomes the partition's lowest offset. -1 keeps no
	// record, emptying the partition.
	Offset int64
}

// DeleteRecordsResult is what became of a request to remove records.
type DeleteRecordsResult struct {
	// Partition is the partition's number.
	Partition int32
	// LowWatermark is the partition's lowest offset after the removal, or
	// -1 when the records were not removed.
	LowWatermark int64
	// Err is why the records were not removed.
	Err error
}

// DeleteRecords removes the records below an offset from each partition
// asked for, in the order they were asked for. An offset beyond the
// partition's log end, or below -1, removes nothing and is an error. An
// offset at or below the partition's lowest offset removes nothing and is
// not an error.
func (e *Engine) DeleteRecords(ctx context.Context, stream string, partitions []DeleteRecordsPartition) []DeleteRecordsResult {
	results := make([]DeleteRecordsResult, len(partitions))
	for i, p := range partitions {
		result := DeleteRecordsResult{Partition: p.Partition, LowWatermark: -1}
		if p.Offset < -1 {
			result.Err = errors.New(errors.OffsetOutOfRange, "offset %d", p.Offset)
			results[i] = result
			continue
		}
		ref := domain.PartitionRef{Stream: stream, Partition: p.Partition}
		w, err := e.store.Watermarks(ctx, ref)
		if err != nil {
			result.Err = err
			results[i] = result
			continue
		}
		// -1 empties the partition: every record there is goes.
		keep := p.Offset
		if keep == -1 {
			keep = w.LogEndOffset
		}
		switch {
		case keep > w.LogEndOffset:
			result.Err = errors.New(errors.OffsetOutOfRange, "offset %d is beyond the log end offset %d", p.Offset, w.LogEndOffset)
		case keep <= w.LogStartOffset:
			// Nothing is below the offset, so the log stays as it
			// is.
			result.LowWatermark = w.LogStartOffset
		default:
			after, err := e.store.Truncate(ctx, ref, keep)
			if err != nil {
				result.Err = err
			} else {
				result.LowWatermark = after.LogStartOffset
			}
		}
		results[i] = result
	}
	return results
}

// InitProducerID gives an idempotent producer its id. A producer starts at
// epoch zero, and numbers its batches from there.
func (e *Engine) InitProducerID(ctx context.Context) (id int64, epoch int16, err error) {
	id, err = e.store.AllocateProducerID(ctx)
	return id, 0, err
}
