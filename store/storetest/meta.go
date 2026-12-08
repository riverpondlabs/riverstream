package storetest

import (
	"context"
	stderrors "errors"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

func testMeta(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()
	s := open(t)

	got, err := s.MetaGet(ctx, "nothing")
	wantNoError(t, err)
	if got != "" {
		t.Errorf("MetaGet of an unset key returned %q", got)
	}

	wantNoError(t, s.MetaPut(ctx, store.MetaClusterID, "cluster-one"))
	got, err = s.MetaGet(ctx, store.MetaClusterID)
	wantNoError(t, err)
	if got != "cluster-one" {
		t.Errorf("MetaGet returned %q, want cluster-one", got)
	}

	// Another key is its own, and a put replaces.
	wantNoError(t, s.MetaPut(ctx, "other", "1"))
	wantNoError(t, s.MetaPut(ctx, store.MetaClusterID, "cluster-two"))
	for key, want := range map[string]string{store.MetaClusterID: "cluster-two", "other": "1"} {
		got, err := s.MetaGet(ctx, key)
		wantNoError(t, err)
		if got != want {
			t.Errorf("MetaGet(%q) = %q, want %q", key, got, want)
		}
	}
}

func testClose(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()
	s := open(t)

	// Run closes the store when the test ends. Close it here and check
	// that calls fail from then on.
	wantNoError(t, s.Close())
	wantCode(t, s.Ping(ctx), errors.Unavailable)

	calls := []struct {
		name string
		call func() error
	}{
		{"CreateStream", func() error {
			_, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1})
			return err
		}},
		{"GetStream", func() error { _, err := s.GetStream(ctx, "orders"); return err }},
		{"ListStreams", func() error { _, err := s.ListStreams(ctx, nil); return err }},
		{"Append", func() error {
			_, err := s.Append(ctx, domain.PartitionRef{Stream: "orders", Partition: 0}, nil)
			return err
		}},
		{"Read", func() error {
			_, err := s.Read(ctx, domain.PartitionRef{Stream: "orders", Partition: 0}, 0, domain.ReadLimit{MaxBytes: 1})
			return err
		}},
		{"AllocateProducerID", func() error { _, err := s.AllocateProducerID(ctx); return err }},
		{"GetGroup", func() error { _, err := s.GetGroup(ctx, "workers"); return err }},
		{"ListGroups", func() error { _, err := s.ListGroups(ctx); return err }},
		{"FetchOffsets", func() error { _, err := s.FetchOffsets(ctx, "workers", nil); return err }},
		{"MetaGet", func() error { _, err := s.MetaGet(ctx, "k"); return err }},
		{"MetaPut", func() error { return s.MetaPut(ctx, "k", "v") }},
	}
	for _, c := range calls {
		t.Run(c.name, func(t *testing.T) { wantCode(t, c.call(), errors.Unavailable) })
	}
	// What only a backend that can vacuum answers fails closed as well.
	if v, ok := store.AsVacuumStore(s); ok {
		if _, err := v.ReclaimableBytes(ctx); !stderrors.Is(err, errors.Unavailable) {
			t.Errorf("ReclaimableBytes after Close = %v, want an Unavailable error", err)
		}
		if _, err := v.Vacuum(ctx, 0); !stderrors.Is(err, errors.Unavailable) {
			t.Errorf("Vacuum after Close = %v, want an Unavailable error", err)
		}
	}
	if err := s.Close(); err != nil {
		t.Errorf("closing twice returned %v", err)
	}
}
