package store

import (
	"context"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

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
	Append(ctx context.Context, ref domain.PartitionRef, batches []*record.Batch) (domain.AppendResult, error)

	// Read returns whole batches from the partition, in offset order. It
	// starts with the batch that holds offset, or the first batch after
	// offset if no batch holds it. The encoded sizes of the batches add up
	// to at most the limit's MaxBytes, unless the limit asks for the first
	// batch regardless. offset must lie between the log start offset and
	// the log end offset, offset included at both ends, or Read fails with
	// errors.OffsetOutOfRange.
	Read(ctx context.Context, ref domain.PartitionRef, offset int64, limit domain.ReadLimit) (domain.PartitionData, error)

	// Watermarks returns the bounds of the partition's log.
	Watermarks(ctx context.Context, ref domain.PartitionRef) (domain.Watermarks, error)

	// Extents returns the extents of the batches from offset on, in offset
	// order. The first is the batch that holds offset, or the first batch
	// after offset if no batch holds it, as Read starts with it. At most
	// limit batches are returned, and none when limit is not positive. The
	// records are not read. offset must lie where Read takes it, or Extents
	// fails with errors.OffsetOutOfRange.
	Extents(ctx context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error)

	// ExtentsBefore returns the extents of the batches that end before
	// offset, the newest first. At most limit batches are returned, and none
	// when limit is not positive. The records are not read. offset must lie
	// where Read takes it, or ExtentsBefore fails with
	// errors.OffsetOutOfRange.
	ExtentsBefore(ctx context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error)

	// WatermarksMany returns the bounds of each partition named, in the
	// order named. A partition that is not there has its error in its
	// place, and the others are still told of.
	WatermarksMany(ctx context.Context, refs []domain.PartitionRef) ([]domain.PartitionWatermark, error)

	// OffsetForTimestamp returns the offset and timestamp of the first
	// record whose timestamp is at or after timestamp, so that every record
	// before the offset is older than it. found is false when no record is.
	OffsetForTimestamp(ctx context.Context, ref domain.PartitionRef, timestamp int64) (offset, at int64, found bool, err error)

	// MaxTimestamp returns the offset of the first record with the
	// partition's latest timestamp, and that timestamp. found is false
	// when the log is empty.
	MaxTimestamp(ctx context.Context, ref domain.PartitionRef) (offset int64, timestamp int64, found bool, err error)

	// Truncate removes every record with an offset below newLogStart,
	// which becomes the log start offset unless it is at or below the
	// current one, in which case nothing changes. newLogStart must not be
	// negative and may be at most the log end offset, or Truncate fails
	// with errors.OffsetOutOfRange. The log end offset does not move.
	//
	// A backend may do the work in pieces, each a transaction of its own.
	// Between the pieces, and after a call that fails on the way, the log
	// is whole: it holds whole batches only, its log start offset is no
	// higher than its lowest batch, and its size is what it holds. A later
	// call with the same newLogStart finishes the work.
	Truncate(ctx context.Context, ref domain.PartitionRef, newLogStart int64) (domain.Watermarks, error)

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
	//
	// A backend that keeps the batches past the call copies them, as
	// Append does: what the caller does with them afterwards is of no
	// consequence.
	Replace(ctx context.Context, ref domain.PartitionRef, from, to int64, batches []*record.Batch) error
}

// ErrClosed is what a backend returns from a call made after Close.
func ErrClosed() error {
	return errors.New(errors.Unavailable, "the storage backend is closed")
}
