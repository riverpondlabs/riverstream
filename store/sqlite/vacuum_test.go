package sqlite

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

// largeBatch returns a batch of one record whose value is size bytes, which
// spans pages of the database and makes the file grow.
func largeBatch(size int) *record.Batch {
	b := record.NewBuilder()
	b.Add(0, 0, nil, bytes.Repeat([]byte{6}, size), nil)
	return mustBuild(b)
}

// TestVacuumGivesTheFileItsSpaceBack is what a vacuum is for: records that
// were truncated out leave the file as large as it grew to hold them, and a
// vacuum gives the room back, on the disk and not only to be reused.
func TestVacuumGivesTheFileItsSpaceBack(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	v, ok := store.AsVacuumStore(s)
	if !ok {
		t.Fatal("the SQLite backend cannot vacuum")
	}

	st, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	for range 32 {
		if _, err := s.Append(ctx, ref, []*record.Batch{largeBatch(64 << 10)}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	// All but the last batch goes, and with it most of what was written.
	if _, err := s.Truncate(ctx, ref, 31); err != nil {
		t.Fatalf("Truncate: %v", err)
	}

	// What was removed is room the file holds for reuse, and the file is
	// folded down to what it holds before it is measured, so that the
	// comparison is of the file and not of where its pages happen to be.
	b := s.(*Backend)
	db, done, err := b.log(ctx, ref, true)
	if err != nil {
		t.Fatalf("log: %v", err)
	}
	_, _ = db.writes.Exec(`pragma wal_checkpoint(truncate)`)
	done()
	streamPath := b.logs.file(st.ID)
	before, err := os.Stat(streamPath)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	reclaimable, err := v.ReclaimableBytes(ctx)
	if err != nil {
		t.Fatalf("ReclaimableBytes: %v", err)
	}
	if reclaimable <= 512<<10 {
		t.Fatalf("ReclaimableBytes = %d after truncating away two mebibytes", reclaimable)
	}

	reclaimed, err := v.Vacuum(ctx, 0)
	if err != nil {
		t.Fatalf("Vacuum: %v", err)
	}
	if reclaimed != reclaimable {
		t.Errorf("Vacuum gave back %d bytes, want the %d that were reclaimable", reclaimed, reclaimable)
	}
	if left, err := v.ReclaimableBytes(ctx); err != nil || left != 0 {
		t.Errorf("ReclaimableBytes after a vacuum = %d, %v; want nothing", left, err)
	}
	after, err := os.Stat(streamPath)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if grown := before.Size() - after.Size(); grown <= 512<<10 {
		t.Errorf("the file shrank by %d bytes, from %d to %d", grown, before.Size(), after.Size())
	}
}

// TestVacuumOfAMemoryDatabaseGivesTheRoomBack checks that a database with no
// file is vacuumed the same as one with a file: what it gives back is room
// in the process.
func TestVacuumOfAMemoryDatabaseGivesTheRoomBack(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, memory)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	v, ok := store.AsVacuumStore(s)
	if !ok {
		t.Fatal("the SQLite backend cannot vacuum")
	}
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	for range 32 {
		if _, err := s.Append(ctx, ref, []*record.Batch{largeBatch(64 << 10)}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if _, err := s.Truncate(ctx, ref, 31); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	reclaimed, err := v.Vacuum(ctx, 0)
	if err != nil {
		t.Fatalf("Vacuum: %v", err)
	}
	if reclaimed <= 512<<10 {
		t.Errorf("Vacuum of a memory database gave back %d bytes, want most of two mebibytes", reclaimed)
	}
	if left, err := v.ReclaimableBytes(ctx); err != nil || left != 0 {
		t.Errorf("ReclaimableBytes after a vacuum = %d, %v; want nothing", left, err)
	}
}
