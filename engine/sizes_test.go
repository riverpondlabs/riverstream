package engine

import (
	"context"
	stderrors "errors"
	"slices"
	"testing"

	"github.com/riverpondlabs/riverstream/errors"
)

func TestPartitionSizes(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 2, nil)
	a, b := stamped(1000, "a", "1"), stamped(2000, "b", "2")
	produce(ctx, t, e, "orders", 0, a, b)

	// What the log holds, and nothing for a partition nothing was written
	// to.
	want := []PartitionSize{{Partition: 0, SizeBytes: int64(a.Size() + b.Size())}, {Partition: 1}}
	if got := e.PartitionSizes(ctx, "orders", []int32{0, 1}); !slices.Equal(got, want) {
		t.Errorf("PartitionSizes = %+v, want %+v", got, want)
	}

	// A partition that is not there is an error in its place, as a stream
	// that is not there is.
	if got := e.PartitionSizes(ctx, "orders", []int32{0, 7}); got[0].Err != nil || got[1].Err == nil || !stderrors.Is(got[1].Err, errors.UnknownPartition) || got[1].Partition != 7 {
		t.Errorf("PartitionSizes of a partition that is not there = %+v", got)
	}
	if got := e.PartitionSizes(ctx, "nope", []int32{0}); got[0].Err == nil || !stderrors.Is(got[0].Err, errors.UnknownStream) {
		t.Errorf("PartitionSizes of a stream that is not there = %+v", got)
	}

	// Only what is left counts.
	for _, r := range e.DeleteRecords(ctx, "orders", []DeleteRecordsPartition{{Partition: 0, Offset: 1}}) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	if got := e.PartitionSizes(ctx, "orders", []int32{0}); got[0].Err != nil || got[0].SizeBytes != int64(b.Size()) {
		t.Errorf("after a truncation PartitionSizes = %+v, want the last batch's %d bytes", got[0], b.Size())
	}
}
