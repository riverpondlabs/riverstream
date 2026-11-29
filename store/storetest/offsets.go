package storetest

import (
	"context"
	"github.com/riverpondlabs/riverstream/domain"
	"testing"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// offsetFixture is what the offset tests start from: a backend with a stream
// "orders" of three partitions, a stream "clicks" of one, and a consumer
// group "workers" that has committed nothing.
type offsetFixture struct {
	s      store.Store
	orders [3]domain.PartitionRef
	clicks domain.PartitionRef
}

func newOffsetFixture(t *testing.T, open func(*testing.T) store.Store) *offsetFixture {
	t.Helper()
	f := &offsetFixture{s: open(t)}
	ctx := context.Background()
	create(ctx, t, f.s, "orders", nil)
	_, err := f.s.CreateStream(ctx, domain.NewStream{Name: "clicks", Partitions: 1})
	wantNoError(t, err)
	for i := range f.orders {
		f.orders[i] = domain.PartitionRef{Stream: "orders", Partition: int32(i)}
	}
	f.clicks = domain.PartitionRef{Stream: "clicks", Partition: 0}
	_, err = f.s.PutGroup(ctx, store.GroupRecord{Name: "workers", State: "Empty"}, 0)
	wantNoError(t, err)
	return f
}

// commit commits positions and fails unless their errors are want, in order.
func (f *offsetFixture) commit(t *testing.T, want ...error) {
	t.Helper()
	ctx := context.Background()
	commits := []store.OffsetCommit{
		{Partition: f.orders[0], Offset: 5, LeaderEpoch: 2, Metadata: stringPtr("after the first")},
		{Partition: f.orders[1], Offset: 1, LeaderEpoch: -1},
		{Partition: domain.PartitionRef{Stream: "missing", Partition: 0}, Offset: 1},
		{Partition: domain.PartitionRef{Stream: "orders", Partition: 7}, Offset: 1},
	}
	failed, err := f.s.CommitOffsets(ctx, "workers", commits)
	wantNoError(t, err)
	if len(failed) != len(commits) {
		t.Fatalf("CommitOffsets returned %d errors for %d commits", len(failed), len(commits))
	}
	for i, want := range want {
		if (failed[i] == nil) != (want == nil) {
			t.Errorf("commit %d: err = %v, want %v", i, failed[i], want)
		} else if want != nil {
			wantCode(t, failed[i], want)
		}
	}
}

func stringPtr(s string) *string { return &s }

func testOffsets(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()

	t.Run("CommitNeedsAGroup", func(t *testing.T) {
		s := open(t)
		_, err := s.CommitOffsets(ctx, "nobody", []store.OffsetCommit{{Partition: domain.PartitionRef{Stream: "orders", Partition: 0}, Offset: 1}})
		wantCode(t, err, errors.UnknownGroup)
		_, err = s.FetchOffsets(ctx, "nobody", nil)
		wantCode(t, err, errors.UnknownGroup)
	})

	t.Run("CommitAndFetch", func(t *testing.T) {
		f := newOffsetFixture(t, open)
		// The commits to a missing stream and to a missing partition
		// fail on their own; the others are stored.
		f.commit(t, nil, nil, errors.UnknownStream, errors.UnknownPartition)

		got, err := f.s.FetchOffsets(ctx, "workers", []domain.PartitionRef{f.orders[0], f.orders[1], f.clicks})
		wantNoError(t, err)
		if c := got[f.orders[0]]; c.Offset != 5 || c.LeaderEpoch != 2 || c.Metadata == nil || *c.Metadata != "after the first" || c.CommittedAt.IsZero() {
			t.Errorf("orders-0 = %+v, want offset 5 at epoch 2 with a note and a time", c)
		}
		if c := got[f.orders[1]]; c.Offset != 1 || c.LeaderEpoch != -1 || c.Metadata != nil || c.CommittedAt.IsZero() {
			t.Errorf("orders-1 = %+v, want offset 1, no epoch, no note and a time", c)
		}
		if c := got[f.clicks]; c != (store.CommittedOffset{Offset: -1, LeaderEpoch: -1}) {
			t.Errorf("clicks-0 = %+v, want it uncommitted", c)
		}

		// With no partitions, every position the group committed.
		all, err := f.s.FetchOffsets(ctx, "workers", nil)
		wantNoError(t, err)
		if len(all) != 2 {
			t.Errorf("the group has %d committed positions, want 2", len(all))
		}

		// Committing again replaces the position, and a commit without
		// a note clears the note.
		failed, err := f.s.CommitOffsets(ctx, "workers", []store.OffsetCommit{{Partition: f.orders[0], Offset: 7, LeaderEpoch: -1}})
		wantNoError(t, err)
		if failed[0] != nil {
			t.Fatalf("commit: %v", failed[0])
		}
		got, err = f.s.FetchOffsets(ctx, "workers", []domain.PartitionRef{f.orders[0]})
		wantNoError(t, err)
		if c := got[f.orders[0]]; c.Offset != 7 || c.LeaderEpoch != -1 || c.Metadata != nil {
			t.Errorf("orders-0 after the second commit = %+v, want offset 7 and nothing else", c)
		}
	})

	t.Run("DeleteGroupRemovesItsOffsets", func(t *testing.T) {
		f := newOffsetFixture(t, open)
		f.commit(t, nil, nil, errors.UnknownStream, errors.UnknownPartition)
		wantNoError(t, f.s.DeleteGroup(ctx, "workers"))

		_, err := f.s.FetchOffsets(ctx, "workers", nil)
		wantCode(t, err, errors.UnknownGroup)

		// A group created under the same name starts without offsets.
		_, err = f.s.PutGroup(ctx, store.GroupRecord{Name: "workers"}, 0)
		wantNoError(t, err)
		got, err := f.s.FetchOffsets(ctx, "workers", nil)
		wantNoError(t, err)
		if len(got) != 0 {
			t.Errorf("the recreated group has %d committed positions, want none", len(got))
		}
	})

	t.Run("DeleteStreamRemovesItsOffsets", func(t *testing.T) {
		f := newOffsetFixture(t, open)
		failed, err := f.s.CommitOffsets(ctx, "workers", []store.OffsetCommit{
			{Partition: f.orders[0], Offset: 5},
			{Partition: f.clicks, Offset: 2},
		})
		wantNoError(t, err)
		if failed[0] != nil || failed[1] != nil {
			t.Fatalf("commits failed: %v, %v", failed[0], failed[1])
		}
		wantNoError(t, f.s.DeleteStream(ctx, "orders"))

		got, err := f.s.FetchOffsets(ctx, "workers", nil)
		wantNoError(t, err)
		if len(got) != 1 || got[f.clicks].Offset != 2 {
			t.Errorf("after deleting orders the group's positions are %+v, want only clicks at 2", got)
		}
	})

	t.Run("MetadataIsCopied", func(t *testing.T) {
		f := newOffsetFixture(t, open)
		note := "first"
		failed, err := f.s.CommitOffsets(ctx, "workers", []store.OffsetCommit{{Partition: f.orders[0], Offset: 1, Metadata: &note}})
		wantNoError(t, err)
		if failed[0] != nil {
			t.Fatalf("commit: %v", failed[0])
		}
		note = "changed"

		got, err := f.s.FetchOffsets(ctx, "workers", []domain.PartitionRef{f.orders[0]})
		wantNoError(t, err)
		if c := got[f.orders[0]]; c.Metadata == nil || *c.Metadata != "first" {
			t.Errorf("the note is %v, want it unchanged by the caller", c.Metadata)
		}
	})
}
