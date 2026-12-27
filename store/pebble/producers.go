package pebble

import (
	"context"
	"encoding/binary"
	"math"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// nextIDKey is where the next idempotent producer id is kept.
var nextIDKey = []byte{nextIDPrefix}

// loadProducer returns a producer's state on a partition as it is stored, or
// a new state for a producer the partition has not seen. It works on the
// store and on a snapshot.
func loadProducer(r reader, id domain.ID, partition int32, producer int64) (*domain.ProducerState, error) {
	v, ok, err := get(r, producerKey(id, partition, producer))
	if err != nil || !ok {
		return domain.NewProducerState(), err
	}
	return decodeProducer(v, producer)
}

// AllocateProducerID returns the next producer id.
func (b *Backend) AllocateProducerID(ctx context.Context) (int64, error) {
	return write(ctx, b, func(tx *writes) (int64, error) {
		next, err := nextProducerID(b.db)
		if err != nil {
			return 0, err
		}
		if next == math.MaxInt64 {
			return 0, errors.New(errors.Unavailable, "no producer id is left")
		}
		// The counter is advanced first, and the id it held is returned.
		tx.set(nextIDKey, binary.BigEndian.AppendUint64(nil, uint64(next+1)))
		return next, nil
	})
}

// nextProducerID returns the id the next idempotent producer takes, which
// is one when none was given.
func nextProducerID(r reader) (int64, error) {
	v, ok, err := get(r, nextIDKey)
	if err != nil || !ok {
		return 1, err
	}
	if len(v) != offsetLen {
		return 0, errors.New(errors.Unavailable, "the next producer id has %d bytes, not %d", len(v), offsetLen)
	}
	return int64(binary.BigEndian.Uint64(v)), nil
}
