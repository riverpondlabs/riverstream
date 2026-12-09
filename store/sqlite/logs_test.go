package sqlite

import (
	"bytes"
	"context"
	stderrors "errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

func TestStreamFileIsLazyAndRemovedOnDelete(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)

	first, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	firstFile := s.logs.file(first.ID)
	if _, err := os.Stat(firstFile); !stderrors.Is(err, os.ErrNotExist) {
		t.Fatalf("stream file exists right after CreateStream: err = %v", err)
	}

	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	if _, err := s.Append(ctx, ref, []*record.Batch{batch(1, 1)}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if _, err := os.Stat(firstFile); err != nil {
		t.Fatalf("stream file missing after Append: %v", err)
	}

	if err := s.DeleteStream(ctx, "orders"); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if _, err := os.Stat(firstFile + suffix); !stderrors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still present after DeleteStream: err = %v", firstFile+suffix, err)
		}
	}

	second, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1})
	if err != nil {
		t.Fatalf("recreate stream: %v", err)
	}
	if second.ID == first.ID {
		t.Fatalf("recreated stream reused ID %s", second.ID)
	}
	if _, err := s.Append(ctx, ref, []*record.Batch{batch(1, 1)}); err != nil {
		t.Fatalf("Append to recreated stream: %v", err)
	}
	if _, err := os.Stat(s.logs.file(second.ID)); err != nil {
		t.Fatalf("recreated stream file missing: %v", err)
	}
}

func TestDeleteWaitsForAnInFlightHolder(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)

	st, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	if _, err := s.Append(ctx, ref, []*record.Batch{batch(1, 1)}); err != nil {
		t.Fatalf("Append: %v", err)
	}

	removed := make(chan domain.ID, 1)
	prev := logFileRemoved
	logFileRemoved = func(id domain.ID) { removed <- id }
	t.Cleanup(func() { logFileRemoved = prev })

	_, done, err := s.log(ctx, ref, true)
	if err != nil {
		t.Fatalf("hold stream file: %v", err)
	}
	if err := s.DeleteStream(ctx, "orders"); err != nil {
		done()
		t.Fatalf("DeleteStream: %v", err)
	}
	// While the holder still has the file, it has not been removed yet.
	if _, err := os.Stat(s.logs.file(st.ID)); err != nil {
		done()
		t.Fatalf("stream file removed while still held: %v", err)
	}

	done()
	got := <-removed
	if got != st.ID {
		t.Fatalf("removed %s, want %s", got, st.ID)
	}
	if _, err := os.Stat(s.logs.file(st.ID)); !stderrors.Is(err, os.ErrNotExist) {
		t.Fatalf("stream file still present after last holder finished: err = %v", err)
	}
}

func TestLogPoolEvictsByLimit(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	raw, err := openURL(ctx, &url.URL{Scheme: Scheme, Opaque: filepath.ToSlash(path), RawQuery: "max_open_streams=2"})
	if err != nil {
		t.Fatalf("openURL: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	s := raw.(*Backend)

	names := []string{"a", "b", "c"}
	ids := make([]domain.ID, len(names))
	for i, name := range names {
		st, err := s.CreateStream(ctx, domain.NewStream{Name: name, Partitions: 1})
		if err != nil {
			t.Fatalf("CreateStream %s: %v", name, err)
		}
		ids[i] = st.ID
		ref := domain.PartitionRef{Stream: name, Partition: 0}
		if _, err := s.Append(ctx, ref, []*record.Batch{batch(1, byte(i+1))}); err != nil {
			t.Fatalf("Append %s: %v", name, err)
		}
	}

	s.logs.mu.Lock()
	openCount := len(s.logs.open)
	_, aOpen := s.logs.open[ids[0]]
	s.logs.mu.Unlock()
	if openCount != 2 {
		t.Fatalf("open stream files = %d, want 2", openCount)
	}
	if aOpen {
		t.Fatalf("least recently used stream a is still open")
	}

	// Reading the evicted stream reopens it transparently with its records intact.
	read, err := s.Read(ctx, domain.PartitionRef{Stream: "a", Partition: 0}, 0, domain.ReadLimit{MaxBytes: 1 << 20})
	if err != nil {
		t.Fatalf("Read evicted stream: %v", err)
	}
	if len(read.Batches) != 1 {
		t.Fatalf("Read evicted stream returned %d batches, want 1", len(read.Batches))
	}
}

func TestLogPoolClosesIdleStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		path := filepath.Join(t.TempDir(), "stream.db")
		raw, err := openURL(ctx, &url.URL{Scheme: Scheme, Opaque: filepath.ToSlash(path), RawQuery: "stream_idle_timeout=10s"})
		if err != nil {
			t.Fatalf("openURL: %v", err)
		}
		defer func() { _ = raw.Close() }()
		s := raw.(*Backend)

		a, err := s.CreateStream(ctx, domain.NewStream{Name: "a", Partitions: 1})
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.CreateStream(ctx, domain.NewStream{Name: "b", Partitions: 1})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Append(ctx, domain.PartitionRef{Stream: "a", Partition: 0}, []*record.Batch{batch(1, 1)}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Append(ctx, domain.PartitionRef{Stream: "b", Partition: 0}, []*record.Batch{batch(1, 1)}); err != nil {
			t.Fatal(err)
		}

		time.Sleep(11 * time.Second)
		// Using a triggers tidy, which closes idle b.
		if _, err := s.Watermarks(ctx, domain.PartitionRef{Stream: "a", Partition: 0}); err != nil {
			t.Fatal(err)
		}
		s.logs.mu.Lock()
		_, aOpen := s.logs.open[a.ID]
		_, bOpen := s.logs.open[b.ID]
		s.logs.mu.Unlock()
		if !aOpen {
			t.Errorf("active stream a was closed")
		}
		if bOpen {
			t.Errorf("idle stream b is still open after timeout")
		}
	})
}

func TestOpenSweepsOrphanStreamFiles(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	raw, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s := raw.(*Backend)
	live, err := s.CreateStream(ctx, domain.NewStream{Name: "live", Partitions: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Append(ctx, domain.PartitionRef{Stream: "live", Partition: 0}, []*record.Batch{batch(1, 1)}); err != nil {
		t.Fatal(err)
	}
	streamsDir := s.logs.dir
	liveFile := s.logs.file(live.ID)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	orphanID := domain.NewID()
	orphanBase := filepath.Join(streamsDir, orphanID.String()+logFileSuffix)
	for _, suffix := range []string{"", "-wal", "-shm"} {
		if err := os.WriteFile(orphanBase+suffix, []byte("orphan"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	unrelated := filepath.Join(streamsDir, "keep.txt")
	if err := os.WriteFile(unrelated, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	for _, suffix := range []string{"", "-wal", "-shm"} {
		if _, err := os.Stat(orphanBase + suffix); !stderrors.Is(err, os.ErrNotExist) {
			t.Errorf("orphan %s was not swept: err = %v", orphanBase+suffix, err)
		}
	}
	if _, err := os.Stat(liveFile); err != nil {
		t.Errorf("live stream file was removed: %v", err)
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Errorf("unrelated file was removed: %v", err)
	}
}

func TestOldStorageWithStreamsIsRefusedAndEmptyIsUpgraded(t *testing.T) {
	ctx := context.Background()

	// Build a schema-v3 database by temporarily truncating migrationFiles.
	makeV3 := func(t *testing.T, withStream bool) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "stream.db")
		saved := migrationFiles
		migrationFiles = saved[:oneFileThrough]
		defer func() { migrationFiles = saved }()

		s, err := Open(ctx, path)
		if err != nil {
			t.Fatalf("Open v3: %v", err)
		}
		if err := s.MetaPut(ctx, store.MetaClusterID, "cluster-v3"); err != nil {
			t.Fatal(err)
		}
		if p, ok := store.AsPrincipalStore(s); ok {
			if err := p.UpsertPrincipal(ctx, store.PrincipalCredential{Name: "alice", Mechanism: "PLAIN", Credential: []byte("secret")}); err != nil {
				t.Fatal(err)
			}
		}
		if withStream {
			if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		return path
	}

	t.Run("with streams is refused", func(t *testing.T) {
		path := makeV3(t, true)
		if _, err := Open(ctx, path); !stderrors.Is(err, errors.Unsupported) {
			t.Fatalf("Open v3 with streams: err = %v, want Unsupported", err)
		}
	})

	t.Run("empty upgrades and keeps users", func(t *testing.T) {
		path := makeV3(t, false)
		s, err := Open(ctx, path)
		if err != nil {
			t.Fatalf("Open empty v3: %v", err)
		}
		defer func() { _ = s.Close() }()
		if got, err := s.MetaGet(ctx, store.MetaClusterID); err != nil || got != "cluster-v3" {
			t.Errorf("MetaGet = %q, %v; want cluster-v3", got, err)
		}
		p, _ := store.AsPrincipalStore(s)
		if got, err := p.GetPrincipal(ctx, "alice", "PLAIN"); err != nil || string(got.Credential) != "secret" {
			t.Errorf("GetPrincipal = %+v, %v; want alice/secret", got, err)
		}
	})
}

func TestStreamFileFromALaterBuildIsRefused(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	raw, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	s := raw.(*Backend)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	db, done, err := s.log(ctx, ref, true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.writes.Exec(`pragma user_version = 99`); err != nil {
		done()
		t.Fatal(err)
	}
	done()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if _, err := reopened.Watermarks(ctx, ref); !stderrors.Is(err, errors.Unsupported) {
		t.Fatalf("Watermarks on later stream schema: err = %v, want Unsupported", err)
	}
}

func TestAStreamFileIsNotWrittenToWhenItIsOnlyRead(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	s := openAt(t, path)
	stream, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 2})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	refs := []domain.PartitionRef{{Stream: "orders", Partition: 0}, {Stream: "orders", Partition: 1}}
	for _, ref := range refs {
		if _, err := s.Append(ctx, ref, []*record.Batch{batch(2, 1)}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	file := s.logs.file(stream.ID)
	before, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}

	// The storage is opened again, so that every look at the stream opens
	// its file.
	s = openAt(t, path)
	looks := []func() error{
		func() error { _, err := s.Watermarks(ctx, refs[0]); return err },
		func() error { _, err := s.WatermarksMany(ctx, refs); return err },
		func() error { _, err := s.Extents(ctx, refs[0], 0, 10); return err },
		func() error { _, err := s.Read(ctx, refs[0], 0, domain.ReadLimit{MaxBytes: 1 << 20}); return err },
	}
	for _, look := range looks {
		if err := look(); err != nil {
			t.Fatalf("a look at the stream: %v", err)
		}
	}
	db, done, err := s.log(ctx, refs[0], true)
	if err != nil {
		t.Fatalf("holding the stream's file: %v", err)
	}
	written := db.written.Load()
	done()
	if written {
		t.Errorf("the stream's file was written to: it was only looked at")
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close again: %v", err)
	}

	after, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Errorf("looking at the stream's file changed it: %d bytes before, %d after", len(before), len(after))
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(file + suffix); !stderrors.Is(err, os.ErrNotExist) {
			t.Errorf("the file's %s is still there once it is closed: err = %v", suffix, err)
		}
	}
}

// openAt opens the database at path, which is closed by the test unless the
// test closes it.
func openAt(t *testing.T, path string) *Backend {
	t.Helper()
	raw, err := Open(context.Background(), path)
	if err != nil {
		t.Fatalf("Open(%s): %v", path, err)
	}
	return raw.(*Backend)
}

func TestVacuumRespectsMinReclaim(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	v, _ := store.AsVacuumStore(s)

	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "small", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	ref := domain.PartitionRef{Stream: "small", Partition: 0}
	for range 8 {
		if _, err := s.Append(ctx, ref, []*record.Batch{largeBatch(64 << 10)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Truncate(ctx, ref, 7); err != nil {
		t.Fatal(err)
	}
	reclaimable, err := v.ReclaimableBytes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reclaimable == 0 {
		t.Fatal("expected reclaimable bytes after truncate")
	}

	// Asking for more than the file holds leaves it alone.
	freed, err := v.Vacuum(ctx, reclaimable)
	if err != nil {
		t.Fatal(err)
	}
	if freed != 0 {
		t.Errorf("Vacuum(min=%d) freed %d bytes, want 0", reclaimable, freed)
	}
	// Asking for less vacuums it.
	freed, err = v.Vacuum(ctx, reclaimable-1)
	if err != nil {
		t.Fatal(err)
	}
	if freed != reclaimable {
		t.Errorf("Vacuum(min=%d) freed %d bytes, want %d", reclaimable-1, freed, reclaimable)
	}
}
