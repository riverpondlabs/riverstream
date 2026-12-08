package storetest

import (
	"bytes"
	"context"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

func testVacuum(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()
	s := open(t)
	v, ok := store.AsVacuumStore(s)
	if !ok {
		t.Skip("the backend cannot vacuum")
	}

	// A backend that holds nothing has nothing to give back.
	reclaimable, err := v.ReclaimableBytes(ctx)
	wantNoError(t, err)
	if reclaimable != 0 {
		t.Fatalf("ReclaimableBytes of an empty backend = %d, want nothing", reclaimable)
	}

	// Two mebibytes go in, all but one batch comes out, and what came out is
	// what a vacuum is to give back.
	if _, cerr := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); cerr != nil {
		t.Fatalf("CreateStream: %v", cerr)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	value := bytes.Repeat([]byte{1}, 64<<10)
	for range 32 {
		b := record.NewBuilder()
		b.Add(0, 0, nil, value, nil)
		mustAppend(ctx, t, s, ref, mustBuild(t, b, 0, 1000))
	}
	if _, cerr := s.Truncate(ctx, ref, 31); cerr != nil {
		t.Fatalf("Truncate: %v", cerr)
	}
	reclaimable, err = v.ReclaimableBytes(ctx)
	wantNoError(t, err)
	if reclaimable <= 512<<10 {
		t.Fatalf("ReclaimableBytes = %d after truncating away two mebibytes", reclaimable)
	}

	reclaimed, err := v.Vacuum(ctx, 0)
	wantNoError(t, err)
	if reclaimed != reclaimable {
		t.Errorf("Vacuum gave back %d bytes, want the %d that were reclaimable", reclaimed, reclaimable)
	}
	if left, err := v.ReclaimableBytes(ctx); err != nil || left != 0 {
		t.Errorf("ReclaimableBytes after a vacuum = %d, %v; want nothing", left, err)
	}
}
