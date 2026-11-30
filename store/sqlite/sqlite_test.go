package sqlite

import (
	"bytes"
	"context"
	stderrors "errors"
	"github.com/riverpondlabs/riverstream/domain"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/storetest"
)

// batch returns a batch of n one-byte records.
func batch(n int, fill byte) *record.Batch {
	b := record.NewBuilder()
	for i := range n {
		b.Add(int32(i), int64(i), nil, []byte{fill}, nil)
	}
	return mustBuild(b)
}

// idempotent returns a batch of n records from an idempotent producer.
func idempotent(producerID int64, epoch int16, sequence int32, n int) *record.Batch {
	b := record.NewBuilder().SetProducer(producerID, epoch, sequence)
	for i := range n {
		b.Add(int32(i), int64(i), nil, []byte("v"), nil)
	}
	return mustBuild(b)
}

func mustBuild(b *record.Builder) *record.Batch {
	result, err := b.Build(0, 1000)
	if err != nil {
		panic(err)
	}
	return result
}

func TestConformanceFile(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		return openFile(t)
	})
}

func TestConformanceMemory(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		s, err := Open(context.Background(), memory)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		return s
	})
}

// openFile opens a database in a new temporary directory.
func openFile(t *testing.T) *Backend {
	t.Helper()
	path := filepath.Join(t.TempDir(), "stream.db")
	s, err := Open(context.Background(), path)
	if err != nil {
		t.Fatalf("Open(%s): %v", path, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s.(*Backend)
}

func TestDataSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	stream, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 2, Config: map[string]string{"retention.ms": "60000"}})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	appended := []*record.Batch{batch(3, 1), batch(2, 2), idempotent(9, 0, 0, 1)}
	for _, b := range appended {
		if _, err := s.Append(ctx, ref, []*record.Batch{b}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	detail := []byte(`{"members":["a"]}`)
	if _, err := s.PutGroup(ctx, store.GroupRecord{Name: "workers", ProtocolType: "consumer", State: "Stable", Detail: detail}, 0); err != nil {
		t.Fatalf("PutGroup: %v", err)
	}
	if _, err := s.CommitOffsets(ctx, "workers", []store.OffsetCommit{{Partition: ref, Offset: 3, LeaderEpoch: -1}}); err != nil {
		t.Fatalf("CommitOffsets: %v", err)
	}
	principals, ok := store.AsPrincipalStore(s)
	if !ok {
		t.Fatal("the SQLite backend does not hold principals")
	}
	if err := principals.UpsertPrincipal(ctx, store.PrincipalCredential{Name: "alice", Mechanism: "PLAIN", Credential: []byte("pw")}); err != nil {
		t.Fatalf("UpsertPrincipal: %v", err)
	}
	if err := s.MetaPut(ctx, store.MetaClusterID, "cluster-one"); err != nil {
		t.Fatalf("MetaPut: %v", err)
	}
	if id, err := s.AllocateProducerID(ctx); err != nil || id != 1 {
		t.Fatalf("AllocateProducerID = %d, %v; want 1", id, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open again: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })

	again, err := reopened.GetStream(ctx, "orders")
	if err != nil {
		t.Fatalf("GetStream: %v", err)
	}
	if again != stream {
		t.Errorf("the stream came back as %+v, want %+v", again, stream)
	}
	config, err := reopened.GetStreamConfig(ctx, "orders")
	if err != nil || config["retention.ms"] != "60000" {
		t.Errorf("GetStreamConfig = %v, %v; want retention.ms 60000", config, err)
	}

	data, err := reopened.Read(ctx, ref, 0, domain.ReadLimit{MaxBytes: 1 << 20})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(data.Batches) != len(appended) || data.LogEndOffset != 6 {
		t.Fatalf("the log came back as %d batches ending at %d, want %d ending at 6", len(data.Batches), data.LogEndOffset, len(appended))
	}
	for i, want := range appended {
		// Each batch is stored whole, with the offset it was assigned.
		if got := data.Batches[i]; got.Size() != want.Size() || got.LastOffset() != want.LastOffset()+[]int64{0, 3, 5}[i] {
			t.Errorf("batch %d came back as %d bytes ending at %d, want %d bytes ending at %d", i, got.Size(), got.LastOffset(), want.Size(), want.LastOffset()+[]int64{0, 3, 5}[i])
		}
	}
	// The producer's sequence is remembered: its batch is a duplicate now.
	result, err := reopened.Append(ctx, ref, []*record.Batch{idempotent(9, 0, 0, 1)})
	if err != nil || !result.Duplicate || result.BaseOffset != 5 {
		t.Errorf("a retried batch after the reopen = %+v, %v; want a duplicate at offset 5", result, err)
	}
	if id, err := reopened.AllocateProducerID(ctx); err != nil || id != 2 {
		t.Errorf("AllocateProducerID after the reopen = %d, %v; want 2", id, err)
	}

	group, err := reopened.GetGroup(ctx, "workers")
	if err != nil || group.Version != 1 || group.State != "Stable" || !bytes.Equal(group.Detail, detail) {
		t.Errorf("GetGroup = %+v, %v", group, err)
	}
	committed, err := reopened.FetchOffsets(ctx, "workers", nil)
	if err != nil || committed[ref].Offset != 3 {
		t.Errorf("FetchOffsets = %+v, %v; want orders-0 at 3", committed, err)
	}
	reopenedPrincipals, ok := store.AsPrincipalStore(reopened)
	if !ok {
		t.Fatal("the reopened backend does not hold principals")
	}
	principal, err := reopenedPrincipals.GetPrincipal(ctx, "alice", "PLAIN")
	if err != nil || !bytes.Equal(principal.Credential, []byte("pw")) {
		t.Errorf("GetPrincipal = %+v, %v", principal, err)
	}
	if got, err := reopened.MetaGet(ctx, store.MetaClusterID); err != nil || got != "cluster-one" {
		t.Errorf("MetaGet = %q, %v; want cluster-one", got, err)
	}
}

func TestDatabasePragmas(t *testing.T) {
	s := openFile(t)
	for pragma, want := range map[string]string{"journal_mode": "wal", "foreign_keys": "1", "synchronous": "1"} {
		var got string
		if err := s.reads.QueryRow("pragma " + pragma).Scan(&got); err != nil {
			t.Fatalf("pragma %s: %v", pragma, err)
		}
		if got != want {
			t.Errorf("pragma %s = %q, want %q", pragma, got, want)
		}
	}
}

func TestWriteLockedByAnotherConnection(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	// A busy timeout short enough for the test to wait out.
	s, err := openURL(ctx, &url.URL{Scheme: Scheme, Opaque: filepath.ToSlash(path), RawQuery: "busy_timeout=100ms"})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	// A second handle on the same file stands in for another process.
	other, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer other.Close()

	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	lock, err := other.(*Backend).writes.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin a write on the other handle: %v", err)
	}
	defer func() { _ = lock.Rollback() }()
	if _, err := lock.ExecContext(ctx, `update stream_partitions set size_bytes = 0`); err != nil {
		t.Fatalf("take the write lock: %v", err)
	}

	start := time.Now()
	_, err = s.Append(ctx, ref, []*record.Batch{batch(1, 1)})
	if !stderrors.Is(err, errors.Unavailable) {
		t.Fatalf("Append while locked: err = %v, want Unavailable", err)
	}
	if waited := time.Since(start); waited < 50*time.Millisecond {
		t.Errorf("Append gave up after %v, without waiting the 100ms busy timeout", waited)
	}
	// A reader is not held up by the write lock.
	if _, err := s.Read(ctx, ref, 0, domain.ReadLimit{MaxBytes: 1 << 20}); err != nil {
		t.Errorf("Read while locked: %v", err)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatalf("release the write lock: %v", err)
	}
	if _, err := s.Append(ctx, ref, []*record.Batch{batch(1, 1)}); err != nil {
		t.Errorf("Append after the lock was released: %v", err)
	}
}

func TestDatabaseFromALaterBuildIsRefused(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	// A later build would have left a migration this one does not.
	if _, err := s.(*Backend).writes.Exec(`insert into schema_migrations (version, applied_at) values (?, 0)`, len(migrationFiles)+1); err != nil {
		t.Fatalf("fake a later schema: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	_, err = Open(ctx, path)
	if !stderrors.Is(err, errors.Unsupported) {
		t.Fatalf("Open a database from a later build: err = %v, want Unsupported", err)
	}
}

func TestParseOptions(t *testing.T) {
	defaults := defaultOptions()
	oneConnection := defaults
	oneConnection.maxOpenConns = 1
	cases := []struct {
		url  string
		path string
		want options
	}{
		{"sqlite:data/stream.db", "data/stream.db", defaults},
		{"sqlite:///var/lib/riverstream/stream.db", "/var/lib/riverstream/stream.db", defaults},
		{"sqlite:///D:/data/stream.db", "D:/data/stream.db", defaults},
		{"sqlite:D:/data/stream.db", "D:/data/stream.db", defaults},
		{"sqlite::memory:", memory, oneConnection},
		{"sqlite::memory:?max_open_conns=4", memory, oneConnection},
		{"sqlite:data/stream.db?busy_timeout=2s&synchronous=full&max_open_conns=3", "data/stream.db", options{busyTimeout: 2 * time.Second, synchronous: "full", maxOpenConns: 3}},
	}
	for _, c := range cases {
		t.Run(c.url, func(t *testing.T) {
			got, path, err := parseOptions(mustParse(t, c.url))
			if err != nil {
				t.Fatalf("parseOptions: %v", err)
			}
			if path != c.path {
				t.Errorf("path = %q, want %q", path, c.path)
			}
			if got != c.want {
				t.Errorf("options = %+v, want %+v", got, c.want)
			}
		})
	}

	for _, rawURL := range []string{
		"sqlite:",
		"sqlite://nowhere/stream.db",
		"sqlite:data/stream.db?mode=wal",
		"sqlite:data/stream.db?busy_timeout=soon",
		"sqlite:data/stream.db?busy_timeout=0s",
		"sqlite:data/stream.db?synchronous=maybe",
		"sqlite:data/stream.db?max_open_conns=0",
		"sqlite:data/stream.db?max_open_conns=many",
		"sqlite:data/stream.db?max_open_conns=2&max_open_conns=3",
	} {
		t.Run("rejects "+rawURL, func(t *testing.T) {
			if _, _, err := parseOptions(mustParse(t, rawURL)); !stderrors.Is(err, errors.InvalidArgument) {
				t.Fatalf("err = %v, want InvalidArgument", err)
			}
		})
	}
}

func TestFactoryThroughTheRegistry(t *testing.T) {
	registry := store.NewRegistry()
	registry.Register(Scheme, Factory)

	s, err := registry.Open(context.Background(), "sqlite::memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	_, err = registry.Open(context.Background(), "sqlite:data/stream.db?nope=1")
	if !stderrors.Is(err, errors.InvalidArgument) {
		t.Errorf("Open with a bad option: err = %v, want InvalidArgument", err)
	}
}

func TestOpenCreatesTheDirectory(t *testing.T) {
	s, err := Open(context.Background(), filepath.Join(t.TempDir(), "data", "nested", "stream.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// A URL with a relative path, which is how the package documents a database
// under the working directory, keeps the database there.
func TestOpenARelativeURL(t *testing.T) {
	t.Chdir(t.TempDir())
	s, err := openURL(context.Background(), mustParse(t, "sqlite:data/stream.db"))
	if err != nil {
		t.Fatalf("Open sqlite:data/stream.db: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err := os.Stat(filepath.Join("data", "stream.db")); err != nil {
		t.Errorf("the database is not under the working directory: %v", err)
	}
}

// Location tells of the directory the database file is in, found from the
// working directory as it is when the database is opened, and of the room on
// its volume. A memory database is nowhere on a disk.
func TestLocation(t *testing.T) {
	ctx := context.Background()
	// Every backend of this package says where it is.
	locationOf := func(s store.Store) store.Location {
		t.Helper()
		l, ok := store.AsLocationStore(s)
		if !ok {
			t.Fatal("the backend says nowhere")
		}
		return l.Location()
	}
	dir := t.TempDir()
	s, err := Open(ctx, filepath.Join(dir, "stream.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	where := locationOf(s)
	if where.Dir != abs {
		t.Errorf("Dir = %q, want %q", where.Dir, abs)
	}
	if where.TotalBytes <= 0 || where.UsableBytes <= 0 || where.UsableBytes > where.TotalBytes {
		t.Errorf("the volume has %d bytes, %d usable; want room, and no more usable than there is", where.TotalBytes, where.UsableBytes)
	}

	// A relative path is under the working directory as it is when the
	// database is opened, and told of as absolute from then on, wherever
	// the working directory goes after.
	t.Chdir(t.TempDir())
	rel, err := Open(ctx, filepath.Join("data", "stream.db"))
	if err != nil {
		t.Fatalf("Open a relative path: %v", err)
	}
	t.Cleanup(func() { _ = rel.Close() })
	abs, err = filepath.Abs("data")
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	if where := locationOf(rel); where.Dir != abs {
		t.Errorf("Dir = %q, want %q", where.Dir, abs)
	}

	// A memory database is nowhere on a disk.
	m, err := Open(ctx, memory)
	if err != nil {
		t.Fatalf("Open a memory database: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	if where := locationOf(m); where != (store.Location{Dir: memory, TotalBytes: -1, UsableBytes: -1}) {
		t.Errorf("a memory database is at %+v, want nowhere", where)
	}
}

func TestCancelledContextIsReturnedAsItself(t *testing.T) {
	s := openFile(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// A caller tells a cancellation from a fault by the error.
	if _, err := s.ListStreams(ctx, nil); !stderrors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

func openURL(ctx context.Context, u *url.URL) (store.Store, error) {
	return Factory(ctx, store.Options{URL: u})
}

func mustParse(t *testing.T, rawURL string) *url.URL {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse %q: %v", rawURL, err)
	}
	return u
}

// A batch whose stored bytes no longer read is corrupt, not a backend that
// is merely unavailable.
func TestCorruptStoredBatch(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	if _, err := s.Append(ctx, ref, []*record.Batch{batch(1, 1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.writes.Exec(`update batches set data = x'00' where stream_id = (select seq from streams where name = 'orders')`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(ctx, ref, 0, domain.ReadLimit{MaxBytes: 1 << 20}); !stderrors.Is(err, errors.CorruptRecord) {
		t.Fatalf("Read of a corrupt batch = %v, want a corrupt record", err)
	}
}

// plan is how the database answers a query: a line for each step of it.
func plan(t *testing.T, s *Backend, query string, args ...any) []string {
	t.Helper()
	rows, err := s.reads.QueryContext(context.Background(), "explain query plan "+query, args...)
	if err != nil {
		t.Fatalf("explain the plan of %q: %v", query, err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var id, parent, other int
		var detail string
		if err := rows.Scan(&id, &parent, &other, &detail); err != nil {
			t.Fatalf("read a plan: %v", err)
		}
		lines = append(lines, detail)
	}
	return lines
}

// Every walk of a partition's batches starts where it is asked to. The
// database keeps no statistics for its planner, and a search of the batches by
// stream and partition alone, however natural it looks, walks past every batch
// of the partition before the one asked for: a read at the end of a long
// partition took seconds, and held a reader's connection all the while.
func TestAWalkOfTheBatchesStartsWhereItIsAskedTo(t *testing.T) {
	s := openFile(t)
	var (
		stream    int64 = 1
		partition int32 = 0
		from, n   int64 = 0, 1
	)
	queries := []struct {
		name  string
		query string
		args  []any
	}{
		{"a read", readBatches, []any{stream, partition, stream, partition, from}},
		{"extents", batchExtents, []any{stream, partition, stream, partition, from, n}},
		{"extents back from an offset", batchExtentsBefore, []any{stream, partition, from, from, n}},
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			lines := plan(t, s, q.query, q.args...)
			seeks := false
			for _, line := range lines {
				switch {
				case strings.Contains(line, "TEMP B-TREE"):
					t.Errorf("the plan sorts what it walks: %q", line)
				case strings.HasPrefix(line, "SEARCH batches USING PRIMARY KEY (stream_id=? AND partition=?)"):
					t.Errorf("the plan walks the partition from its start: %q", line)
				case strings.Contains(line, "first_offset>"), strings.Contains(line, "first_offset<"), strings.Contains(line, "batches_by_last_offset"):
					seeks = true
				}
			}
			if !seeks {
				t.Errorf("the plan seeks nothing:\n%s", strings.Join(lines, "\n"))
			}
		})
	}
}

// A migration whose bytes changed after it was applied is refused when the
// database is opened again, rather than running a schema the record does not
// describe.
func TestChangedMigrationIsRefused(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "stream.db")
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := s.(*Backend).writes.Exec(`update schema_migrations set checksum = 'not the migration' where version = 1`); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, path); !stderrors.Is(err, errors.Unsupported) {
		t.Fatalf("Open of a database with a changed migration = %v, want unsupported", err)
	}
}
