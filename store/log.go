package store

import (
	"context"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// PartitionRef names one partition of a stream.
type PartitionRef struct {
	// Stream is the name of the stream.
	Stream string
	// Partition is the partition's number.
	Partition int32
}

// Watermarks bound a partition's log. Offsets are assigned from zero, and
// each record takes the next one.
type Watermarks struct {
	// LogStartOffset is the offset of the lowest record still in the log.
	LogStartOffset int64
	// LogEndOffset is the offset the next record will get. No record has
	// this offset or a higher one.
	LogEndOffset int64
	// SizeBytes is the encoded size of the records in the log.
	SizeBytes int64
}

// AppendResult reports what Append did.
type AppendResult struct {
	// BaseOffset is the offset the first appended record got. For a
	// duplicate, it is the offset the batch got when it was first appended.
	BaseOffset int64
	// LogStartOffset and LogEndOffset bound the log after the append. For
	// a duplicate, they bound the log as it is.
	LogStartOffset int64
	LogEndOffset   int64
	// Duplicate is set when an idempotent producer sent a batch it had
	// appended before. Nothing was appended.
	Duplicate bool
}

// ReadLimit bounds a Read.
type ReadLimit struct {
	// MaxBytes is the largest encoded size the batches returned may add
	// up to.
	MaxBytes int
	// MinOneBatch makes Read return the first batch even when that batch
	// alone is larger than MaxBytes, so that a reader always makes
	// progress. Without it, no batch is returned in that case.
	MinOneBatch bool
}

// PartitionData is what Read returns: a partition's watermarks and the
// batches read from it, as of one moment.
type PartitionData struct {
	Watermarks
	// Batches are the batches read, in offset order.
	Batches []*record.Batch
}

// LogStore holds the records of a stream.
type LogStore interface {
	// Append appends batches to the partition and assigns their offsets:
	// the first record of the first batch gets the partition's log end
	// offset, and every following record the next one. Either every batch
	// is appended or none is. It fails with errors.UnknownStream or
	// errors.UnknownPartition if the partition does not exist.
	//
	// A batch whose ProducerID is not negative continues an idempotent
	// producer's sequence on the partition, and Append enforces that. A
	// batch from an epoch the producer has superseded fails with
	// errors.InvalidProducerEpoch. One that does not continue the sequence
	// fails with errors.OutOfOrderSequence. One the producer appended before
	// is not appended again: the result reports it as a duplicate.
	//
	// The batches stay the caller's, bytes included: a backend that keeps
	// them past the call copies them, so that what the caller does with
	// the buffer they were parsed from is of no consequence.
	Append(ctx context.Context, ref PartitionRef, batches []*record.Batch) (AppendResult, error)

	// Read returns whole batches from the partition, in offset order. It
	// starts with the batch that holds offset, or the first batch after
	// offset if no batch holds it. The encoded sizes of the batches add up
	// to at most the limit's MaxBytes, unless the limit asks for the first
	// batch regardless. offset must lie between the log start offset and
	// the log end offset, offset included at both ends, or Read fails with
	// errors.OffsetOutOfRange.
	Read(ctx context.Context, ref PartitionRef, offset int64, limit ReadLimit) (PartitionData, error)

	// Watermarks returns the bounds of the partition's log.
	Watermarks(ctx context.Context, ref PartitionRef) (Watermarks, error)

	// OffsetForTimestamp returns the offset and timestamp of the first
	// record whose timestamp is at or after timestamp, so that every record
	// before the offset is older than it. found is false when no record is.
	OffsetForTimestamp(ctx context.Context, ref PartitionRef, timestamp int64) (offset, at int64, found bool, err error)

	// MaxTimestamp returns the offset of the first record with the
	// partition's latest timestamp, and that timestamp. found is false
	// when the log is empty.
	MaxTimestamp(ctx context.Context, ref PartitionRef) (offset int64, timestamp int64, found bool, err error)

	// Truncate removes every record with an offset below newLogStart,
	// which becomes the log start offset unless it is at or below the
	// current one, in which case nothing changes. newLogStart must not be
	// negative and may be at most the log end offset, or Truncate fails
	// with errors.OffsetOutOfRange. The log end offset does not move.
	Truncate(ctx context.Context, ref PartitionRef, newLogStart int64) (Watermarks, error)

	// Replace swaps every batch that starts at an offset from from, up to
	// but not including to, for the given batches. The log end offset does
	// not move. When from is the log start offset, the log start offset
	// becomes the first batch's first offset, or to when there is no
	// batch. No batch may straddle from or to, and afterwards the batches
	// must be in order and not overlap; otherwise Replace fails with
	// errors.InvalidArgument and changes nothing.
	//
	// The idempotent producer state of a producer whose latest batch was
	// replaced is forgotten with it: a batch that no longer exists cannot
	// be duplicated. Log compaction is what uses Replace.
	Replace(ctx context.Context, ref PartitionRef, from, to int64, batches []*record.Batch) error
}

// ErrClosed is what a backend returns from a call made after Close.
func ErrClosed() error {
	return errors.New(errors.Unavailable, "the storage backend is closed")
}
