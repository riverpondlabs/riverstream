package store

import (
	stderrors "errors"
	"math"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// append is CheckSequence followed by Advance, as a backend does for a batch.
func appendBatch(state *domain.ProducerState, epoch int16, first, last int32) error {
	decision, _, err := state.CheckSequence(epoch, first, last)
	if err != nil {
		return err
	}
	if decision == domain.DuplicateSequence {
		return stderrors.New("duplicate")
	}
	state.Advance(epoch, domain.RecentBatch{FirstSequence: first, LastSequence: last})
	return nil
}

func TestProducerStateSequence(t *testing.T) {
	state := domain.NewProducerState()

	// A new producer starts at zero.
	if err := appendBatch(state, 0, 1, 1); !stderrors.Is(err, errors.OutOfOrderSequence) {
		t.Errorf("a new producer starting at 1: err = %v, want OutOfOrderSequence", err)
	}
	if err := appendBatch(state, 0, 0, 2); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	if err := appendBatch(state, 0, 3, 4); err != nil {
		t.Fatalf("second batch: %v", err)
	}
	if err := appendBatch(state, 0, 7, 7); !stderrors.Is(err, errors.OutOfOrderSequence) {
		t.Errorf("a gap: err = %v, want OutOfOrderSequence", err)
	}
	if err := appendBatch(state, 0, 0, 2); err == nil {
		t.Error("a repeat of the first batch was appended")
	}
	if err := appendBatch(state, 0, 5, 6); err != nil {
		t.Fatalf("third batch after the refusals: %v", err)
	}
	if got, want := state.LastSequence, int32(6); got != want {
		t.Errorf("after the refusals the last sequence is %d, want %d", got, want)
	}
}

func TestProducerStateRemembersFiveBatches(t *testing.T) {
	state := domain.NewProducerState()
	// Batches of two records from sequence 0: the last five start at 2, 4,
	// 6, 8 and 10.
	for i := range 6 {
		if err := appendBatch(state, 0, int32(i*2), int32(i*2+1)); err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
	}
	if len(state.Recent) != domain.MaxRecentBatches {
		t.Fatalf("the state remembers %d batches, want %d", len(state.Recent), domain.MaxRecentBatches)
	}
	for first, want := range map[int32]domain.SequenceDecision{0: 0, 2: domain.DuplicateSequence, 10: domain.DuplicateSequence, 12: domain.AppendSequence} {
		decision, _, err := state.CheckSequence(0, first, first+1)
		if decision != want {
			t.Errorf("sequence %d: decision %d, err %v; want %d", first, decision, err, want)
		}
	}
	if decision, _, _ := state.CheckSequence(0, 12, 13); decision != domain.AppendSequence {
		t.Errorf("the next batch in sequence: decision %d, want domain.AppendSequence", decision)
	}
}

func TestProducerStateEpochs(t *testing.T) {
	state := domain.NewProducerState()
	if err := appendBatch(state, 3, 0, 1); err != nil {
		t.Fatalf("first batch: %v", err)
	}

	// A newer epoch starts over at zero, and only at zero.
	if err := appendBatch(state, 4, 5, 5); !stderrors.Is(err, errors.OutOfOrderSequence) {
		t.Errorf("a newer epoch starting at 5: err = %v, want OutOfOrderSequence", err)
	}
	if err := appendBatch(state, 4, 0, 0); err != nil {
		t.Fatalf("a newer epoch starting at 0: %v", err)
	}

	// The batches of the old epoch are not duplicates any more.
	if err := appendBatch(state, 4, 1, 1); err != nil {
		t.Fatalf("the new epoch's second batch: %v", err)
	}

	// An older epoch is fenced.
	if err := appendBatch(state, 3, 2, 2); !stderrors.Is(err, errors.InvalidProducerEpoch) {
		t.Errorf("an older epoch: err = %v, want InvalidProducerEpoch", err)
	}
	if got, want := state.Epoch, int16(4); got != want {
		t.Errorf("after the refusals the epoch is %d, want %d", got, want)
	}
}

func TestProducerStateSequenceWrapsAround(t *testing.T) {
	// The sequence is an int32 that wraps. A backend cannot be driven to
	// the end of the range through the port, so the rule is tested here.
	near := int32(math.MaxInt32) - 1
	state := &domain.ProducerState{Epoch: 0, LastSequence: near - 1}
	if err := appendBatch(state, 0, near, near+2); err != nil { // ends at math.MinInt32
		t.Fatalf("the batch that crosses the largest int32: %v", err)
	}
	// The next sequence is the smallest int32, as unsigned arithmetic sees it.
	if got, want := state.LastSequence, int32(math.MinInt32); got != want {
		t.Fatalf("the last sequence is %d, want %d", got, want)
	}
	if err := appendBatch(state, 0, math.MinInt32+1, math.MinInt32+1); err != nil {
		t.Fatalf("the batch after the wrap: %v", err)
	}
	// A retry of the batch that crossed the boundary is still a duplicate.
	if err := appendBatch(state, 0, near, near+2); err == nil {
		t.Error("the batch that crossed the boundary was appended twice")
	}
}

func TestProducerStateCloneAndLatestOffset(t *testing.T) {
	if got := domain.NewProducerState().LatestOffset(); got != -1 {
		t.Errorf("LatestOffset of an empty state = %d, want -1", got)
	}
	state := domain.NewProducerState()
	state.Advance(0, domain.RecentBatch{FirstSequence: 0, LastSequence: 1, BaseOffset: 40, LogEndOffset: 42})
	clone := state.Clone()
	if clone.LatestOffset() != 40 {
		t.Errorf("LatestOffset = %d, want 40", clone.LatestOffset())
	}
	// The clone is on its own.
	clone.Recent[0].BaseOffset = 99
	if state.Recent[0].BaseOffset != 40 {
		t.Error("changing the clone changed the original")
	}
}

func TestStreamID(t *testing.T) {
	id := domain.NewID()
	if id.IsZero() {
		t.Fatal("domain.NewID returned the zero ID")
	}
	// It reads as a random UUID: version 4, variant 10.
	if id[6]&0xf0 != 0x40 || id[8]&0xc0 != 0x80 {
		t.Errorf("%s is not a version 4 UUID", id)
	}
	if len(id.String()) != 36 || id.String()[8] != '-' || id.String()[13] != '-' || id.String()[18] != '-' || id.String()[23] != '-' {
		t.Errorf("%s is not in the 8-4-4-4-12 form", id)
	}
	seen := map[domain.ID]struct{}{}
	for range 1000 {
		next := domain.NewID()
		if _, dup := seen[next]; dup {
			t.Fatalf("%s was generated twice", next)
		}
		seen[next] = struct{}{}
	}
	if !(domain.ID{}).IsZero() {
		t.Error("the zero ID does not report itself as zero")
	}
}
