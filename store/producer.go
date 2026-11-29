package store

import (
	"context"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/record"
)

// The idempotent producer's sequence lives in package stream, with the rest of
// the streaming vocabulary. These names stay here for callers that knew the
// storage package first.

// MaxRecentBatches is how many of an idempotent producer's batches a
// partition remembers.
const MaxRecentBatches = domain.MaxRecentBatches

// RecentBatch describes one batch an idempotent producer appended to a
// partition.
type RecentBatch = domain.RecentBatch

// ProducerState is what a partition remembers about one idempotent producer.
type ProducerState = domain.ProducerState

// AppendCheck is what an append does with its batches once every idempotent
// producer's sequence has been checked.
type AppendCheck = domain.AppendCheck

// SequenceDecision is what an append does with a batch from an idempotent
// producer.
type SequenceDecision = domain.SequenceDecision

// The decisions an idempotent producer's sequence takes.
const (
	AppendSequence    = domain.AppendSequence
	DuplicateSequence = domain.DuplicateSequence
)

// NewProducerState returns the state a partition starts an idempotent
// producer with.
func NewProducerState() *ProducerState { return domain.NewProducerState() }

// CheckAppend is the part of Append that every backend shares.
func CheckAppend(base int64, batches []*record.Batch, load func(producerID int64) (*ProducerState, error)) (AppendCheck, error) {
	return domain.CheckAppend(base, batches, load)
}

// ProducerStore allocates the ids of idempotent producers. The sequence state
// itself is kept per partition and enforced by Append.
type ProducerStore interface {
	// AllocateProducerID returns an id that no producer has been given
	// before. Ids are not negative and increase. When no id is left it
	// fails with errors.Unavailable.
	AllocateProducerID(ctx context.Context) (int64, error)
}
