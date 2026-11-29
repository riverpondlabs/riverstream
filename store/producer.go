package store

import ()

import "context"

// ProducerStore allocates the ids of idempotent producers. The sequence state
// itself is kept per partition and enforced by Append, and its vocabulary
// lives in package domain.
type ProducerStore interface {
	// AllocateProducerID returns an id that no producer has been given
	// before. Ids are not negative and increase. When no id is left it
	// fails with errors.Unavailable.
	AllocateProducerID(ctx context.Context) (int64, error)
}
