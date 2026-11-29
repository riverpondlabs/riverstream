package store

import (
	"context"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// MaxRecentBatches is how many of an idempotent producer's batches a
// partition remembers. A producer that retries a batch it already appended
// gets the offsets of the earlier append instead of a second copy, for as
// long as that batch is among these.
const MaxRecentBatches = 5

// RecentBatch describes one batch an idempotent producer appended to a
// partition.
type RecentBatch struct {
	// FirstSequence and LastSequence are the sequence numbers of the
	// batch's first and last records.
	FirstSequence int32
	LastSequence  int32
	// BaseOffset is the offset the batch's first record was assigned.
	BaseOffset int64
	// LogEndOffset is the offset after the batch's last record.
	LogEndOffset int64
}

// ProducerState is what a partition remembers about one idempotent producer:
// the epoch of its latest batch, and the tail of its sequence of batches.
//
// A ProducerState comes from NewProducerState, or from loading one a backend
// persisted. Its zero value is not an empty state.
type ProducerState struct {
	// Epoch is the epoch of the producer's latest batch, or -1 before it
	// has appended one.
	Epoch int16
	// LastSequence is the sequence number of the last record the producer
	// appended, or -1 before it has appended one.
	LastSequence int32
	// Recent holds the producer's last batches, at most MaxRecentBatches,
	// the oldest first.
	Recent []RecentBatch
}

// NewProducerState returns the state a partition starts an idempotent
// producer with, before its first batch.
func NewProducerState() *ProducerState {
	return &ProducerState{Epoch: -1, LastSequence: -1}
}

// Clone returns a copy of the state that shares nothing with it.
func (s *ProducerState) Clone() *ProducerState {
	return &ProducerState{Epoch: s.Epoch, LastSequence: s.LastSequence, Recent: append([]RecentBatch(nil), s.Recent...)}
}

// LatestOffset returns the offset the producer's latest batch starts at, or
// -1 before it has appended one.
func (s *ProducerState) LatestOffset() int64 {
	if len(s.Recent) == 0 {
		return -1
	}
	return s.Recent[len(s.Recent)-1].BaseOffset
}

// SequenceDecision is what Append does with a batch from an idempotent
// producer.
type SequenceDecision uint8

// The decisions.
const (
	// AppendSequence appends the batch.
	AppendSequence SequenceDecision = iota + 1
	// DuplicateSequence does not append the batch, because the producer
	// appended it before. The batch returned with the decision holds its
	// earlier offsets.
	DuplicateSequence
)

// CheckSequence decides whether an idempotent producer may append a batch
// whose records are numbered from firstSequence to lastSequence, given the
// producer's state on the partition.
//
// It fails with errors.InvalidProducerEpoch when the batch is from an epoch the
// producer has superseded, and with errors.OutOfOrderSequence when the batch
// does not continue the sequence. A producer the partition has not seen, or
// one that returned with a newer epoch, continues the sequence from zero.
func (s *ProducerState) CheckSequence(epoch int16, firstSequence, lastSequence int32) (SequenceDecision, RecentBatch, error) {
	if s.Epoch >= 0 && s.Epoch != epoch {
		if epoch < s.Epoch {
			return 0, RecentBatch{}, errors.New(errors.InvalidProducerEpoch, "epoch %d was superseded by epoch %d", epoch, s.Epoch)
		}
		// A newer epoch starts the sequence over, as a new producer does.
		if firstSequence == 0 {
			return AppendSequence, RecentBatch{}, nil
		}
		return 0, RecentBatch{}, errors.New(errors.OutOfOrderSequence, "epoch %d restarts at sequence %d rather than 0", epoch, firstSequence)
	}
	// Sequence numbers wrap around, so they are compared as unsigned.
	if uint32(firstSequence) == uint32(s.LastSequence)+1 {
		return AppendSequence, RecentBatch{}, nil
	}
	for _, recent := range s.Recent {
		if recent.FirstSequence == firstSequence {
			return DuplicateSequence, recent, nil
		}
	}
	return 0, RecentBatch{}, errors.New(errors.OutOfOrderSequence, "sequence %d does not follow %d at epoch %d", firstSequence, s.LastSequence, epoch)
}

// Advance records that the producer appended a batch with the epoch, which
// becomes the latest in its sequence. A batch from a newer epoch makes the
// producer forget the batches before it.
func (s *ProducerState) Advance(epoch int16, batch RecentBatch) {
	if s.Epoch != epoch {
		s.Recent = s.Recent[:0]
		s.Epoch = epoch
	}
	s.LastSequence = batch.LastSequence
	if len(s.Recent) == MaxRecentBatches {
		copy(s.Recent, s.Recent[1:])
		s.Recent[MaxRecentBatches-1] = batch
		return
	}
	s.Recent = append(s.Recent, batch)
}

// AppendCheck is what Append does with its batches once every idempotent
// producer's sequence has been checked.
type AppendCheck struct {
	// Duplicate describes the batch that a producer had appended before.
	// When it is set, nothing is appended.
	Duplicate *RecentBatch
	// Stored is the batches with the offsets they are assigned, which is
	// nil for a duplicate.
	Stored []*record.Batch
	// Next is the offset after the last record appended, which is where
	// the log ends afterwards. For a duplicate it is the offset the
	// batches were to start at, which is where the log still ends.
	Next int64
	// States holds the idempotent producers' states as they are after the
	// append, by producer id. A backend saves each of them.
	States map[int64]*ProducerState
}

// Result is what Append returns for the check. logStart is the partition's
// log start offset.
func (c AppendCheck) Result(logStart int64) AppendResult {
	if c.Duplicate != nil {
		return AppendResult{BaseOffset: c.Duplicate.BaseOffset, LogStartOffset: logStart, LogEndOffset: c.Next, Duplicate: true}
	}
	return AppendResult{BaseOffset: c.firstOffset(), LogStartOffset: logStart, LogEndOffset: c.Next}
}

// firstOffset is the offset the first batch starts at.
func (c AppendCheck) firstOffset() int64 {
	if len(c.Stored) == 0 {
		return c.Next
	}
	return c.Stored[0].BaseOffset
}

// CheckAppend is the part of Append that every backend shares. It decides
// what to do with batches whose first record would take the offset base: it
// checks every idempotent producer's sequence, and assigns the batches their
// offsets.
//
// load returns a producer's state on the partition as the backend stored it.
// A producer the partition has not seen gets a new state, so that load need
// not know one from the other. The states in the returned check are copies,
// and a backend saves them only once the append is committed to.
func CheckAppend(base int64, batches []*record.Batch, load func(producerID int64) (*ProducerState, error)) (AppendCheck, error) {
	// The offset each batch starts at follows from the batches before it,
	// so it is known before anything is appended.
	bases := make([]int64, len(batches))
	next := base
	for i, batch := range batches {
		bases[i] = next
		next += int64(batch.LastOffsetDelta) + 1
	}

	check := AppendCheck{Next: next, States: map[int64]*ProducerState{}}
	for i, batch := range batches {
		if batch.ProducerID < 0 {
			continue
		}
		state, ok := check.States[batch.ProducerID]
		if !ok {
			var err error
			if state, err = load(batch.ProducerID); err != nil {
				return AppendCheck{}, err
			}
			check.States[batch.ProducerID] = state
		}
		lastSequence := batch.BaseSequence + batch.LastOffsetDelta
		decision, duplicate, err := state.CheckSequence(batch.ProducerEpoch, batch.BaseSequence, lastSequence)
		if err != nil {
			return AppendCheck{}, err
		}
		if decision == DuplicateSequence {
			return AppendCheck{Duplicate: &duplicate, Next: base}, nil
		}
		state.Advance(batch.ProducerEpoch, RecentBatch{
			FirstSequence: batch.BaseSequence,
			LastSequence:  lastSequence,
			BaseOffset:    bases[i],
			LogEndOffset:  bases[i] + int64(batch.LastOffsetDelta) + 1,
		})
	}

	check.Stored = make([]*record.Batch, len(batches))
	for i, batch := range batches {
		check.Stored[i] = batch.Rebased(bases[i])
	}
	return check, nil
}

// ProducerStore allocates the ids of idempotent producers. The sequence state
// itself is kept per partition and enforced by Append.
type ProducerStore interface {
	// AllocateProducerID returns an id that no producer has been given
	// before. Ids are not negative and increase. When no id is left it
	// fails with errors.Unavailable.
	AllocateProducerID(ctx context.Context) (int64, error)
}
