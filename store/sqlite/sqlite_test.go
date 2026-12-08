package sqlite

import (
	"bytes"
	"context"
	stderrors "errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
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
	ctx := context.Background()
	s := openFile(t)
	for pragma, want := range map[string]string{"journal_mode": "wal", "foreign_keys": "1", "synchronous": "1"} {
		var got string
		if err := s.catalog.reads.QueryRow("pragma " + pragma).Scan(&got); err != nil {
			t.Fatalf("catalog pragma %s: %v", pragma, err)
		}
		if got != want {
			t.Errorf("catalog pragma %s = %q, want %q", pragma, got, want)
		}
	}
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	db, done, err := s.log(ctx, domain.PartitionRef{Stream: "orders", Partition: 0}, true)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	for pragma, want := range map[string]string{"journal_mode": "wal", "foreign_keys": "1", "synchronous": "1", "cache_size": "-512"} {
		var got string
		if err := db.reads.QueryRow("pragma " + pragma).Scan(&got); err != nil {
			t.Fatalf("stream pragma %s: %v", pragma, err)
		}
		if got != want {
			t.Errorf("stream pragma %s = %q, want %q", pragma, got, want)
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
	if _, err := s.Watermarks(ctx, ref); err != nil {
		t.Fatalf("Watermarks: %v", err)
	}
	db, done, err := other.(*Backend).log(ctx, ref, true)
	if err != nil {
		t.Fatalf("open the stream's file on the other handle: %v", err)
	}
	defer done()
	lock, err := db.writes.BeginTx(ctx, nil)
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
	if _, err := s.(*Backend).catalog.writes.Exec(`insert into schema_migrations (version, applied_at) values (?, 0)`, len(migrationFiles)+1); err != nil {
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
	fourConns := defaults
	fourConns.maxOpenConns = 4
	custom := options{
		busyTimeout:       2 * time.Second,
		synchronous:       "full",
		maxOpenConns:      3,
		maxOpenStreams:    64,
		streamIdleTimeout: 30 * time.Second,
	}
	noIdle := defaults
	noIdle.streamIdleTimeout = 0
	cases := []struct {
		url  string
		path string
		want options
	}{
		{"sqlite:data/stream.db", "data/stream.db", defaults},
		{"sqlite:///var/lib/riverstream/stream.db", "/var/lib/riverstream/stream.db", defaults},
		{"sqlite:///D:/data/stream.db", "D:/data/stream.db", defaults},
		{"sqlite:D:/data/stream.db", "D:/data/stream.db", defaults},
		{"sqlite::memory:", memory, defaults},
		{"sqlite::memory:?max_open_conns=4", memory, fourConns},
		{"sqlite:data/stream.db?busy_timeout=2s&synchronous=full&max_open_conns=3&max_open_streams=64&stream_idle_timeout=30s", "data/stream.db", custom},
		{"sqlite:data/stream.db?stream_idle_timeout=0s", "data/stream.db", noIdle},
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
		"sqlite:data/stream.db?max_open_streams=0",
		"sqlite:data/stream.db?max_open_streams=many",
		"sqlite:data/stream.db?stream_idle_timeout=-1s",
		"sqlite:data/stream.db?stream_idle_timeout=never",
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
	db, done, err := s.log(ctx, ref, true)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	if _, err := db.writes.Exec(`update batches set data = x'00'`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(ctx, ref, 0, domain.ReadLimit{MaxBytes: 1 << 20}); !stderrors.Is(err, errors.CorruptRecord) {
		t.Fatalf("Read of a corrupt batch = %v, want a corrupt record", err)
	}
}

// plan is how a database answers a query: a line for each step of it.
func plan(t *testing.T, d *database, query string, args ...any) []string {
	t.Helper()
	rows, err := d.reads.QueryContext(context.Background(), "explain query plan "+query, args...)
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
// partition alone, however natural it looks, walks past every batch of the
// partition before the one asked for: a read at the end of a long partition
// took seconds, and held a reader's connection all the while.
func TestAWalkOfTheBatchesStartsWhereItIsAskedTo(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatal(err)
	}
	db, done, err := s.log(ctx, domain.PartitionRef{Stream: "orders", Partition: 0}, true)
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	var (
		partition   int32 = 0
		from, to, n int64 = 0, 0, 1
	)
	queries := []struct {
		name  string
		query string
		args  []any
	}{
		{"a read", readBatches, []any{partition, partition, from}},
		{"the first batch that reaches an offset, where a cut looks", batchReaching, []any{partition, from}},
		{"extents", batchExtents, []any{partition, partition, from, n}},
		{"extents back from an offset", batchExtentsBefore, []any{partition, from, to, n}},
		{"the size of what a removal takes", sumBatches, []any{partition, from, to}},
		{"a removal", deleteBatchesQuery, []any{partition, from, to}},
	}
	for _, q := range queries {
		t.Run(q.name, func(t *testing.T) {
			lines := plan(t, db, q.query, q.args...)
			seeks := false
			for _, line := range lines {
				switch {
				case strings.Contains(line, "TEMP B-TREE"):
					t.Errorf("the plan sorts what it walks: %q", line)
				case strings.HasPrefix(line, "SEARCH batches USING PRIMARY KEY (partition=?)"):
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

// truncation is a log of five batches and a cut inside its third, with what
// the truncation leaves: the third batch from the cut, and the two after it.
type truncation struct {
	ref  domain.PartitionRef
	want domain.Watermarks
	// holds is the offset of each batch the log holds afterwards.
	holds []int64
	// size is the size of the batch from the cut.
	size int
}

// newTruncation makes the log on a backend, and what truncating it at offset
// 7 leaves: the batches at 0-2 and 3-4 go, the one at 5-8 is kept from 7, and
// the ones at 9-13 and 14-15 stay.
func newTruncation(ctx context.Context, t *testing.T, s *Backend) truncation {
	t.Helper()
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	b1, b2, b3, b4, b5 := batch(3, 1), batch(2, 2), batch(4, 3), batch(5, 4), batch(2, 5)
	for _, b := range []*record.Batch{b1, b2, b3, b4, b5} {
		if _, err := s.Append(ctx, ref, []*record.Batch{b}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	// Append moved a copy of the third batch to offset 5: its first record
	// at or after 7 is the third.
	kept, err := b3.Rebased(5).From(7)
	if err != nil {
		t.Fatalf("cut the third batch: %v", err)
	}
	return truncation{ref: ref, want: domain.Watermarks{LogStartOffset: 7, LogEndOffset: 16, SizeBytes: int64(kept.Size() + b4.Size() + b5.Size())}, holds: []int64{7, 9, 14}, size: kept.Size()}
}

// check is what the truncation leaves, and fails the test if the log holds
// anything else.
func (tr truncation) check(ctx context.Context, t *testing.T, s *Backend) {
	t.Helper()
	watermarks, err := s.Watermarks(ctx, tr.ref)
	if err != nil {
		t.Fatalf("Watermarks: %v", err)
	}
	if watermarks != tr.want {
		t.Errorf("after the truncation the log is %+v, want %+v", watermarks, tr.want)
	}
	data, err := s.Read(ctx, tr.ref, tr.want.LogStartOffset, domain.ReadLimit{MaxBytes: 1 << 20})
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	var at []int64
	for _, b := range data.Batches {
		at = append(at, b.BaseOffset())
	}
	if !slices.Equal(at, tr.holds) || data.Batches[0].Size() != tr.size {
		t.Errorf("the log holds batches at %v, the first of %d bytes; want %v, the first of %d bytes", at, data.Batches[0].Size(), tr.holds, tr.size)
	}
}

// inPieces shrinks a piece of a truncation for a test, and calls done as each
// piece is committed. It restores both when the test ends.
func inPieces(t *testing.T, batches int, bytes int64, done func()) {
	t.Helper()
	wasBatches, wasBytes, wasDone := truncateBatches, truncateBytes, truncatePieceDone
	truncateBatches, truncateBytes, truncatePieceDone = batches, bytes, done
	t.Cleanup(func() { truncateBatches, truncateBytes, truncatePieceDone = wasBatches, wasBytes, wasDone })
}

// A truncation in pieces ends where one transaction would, however small the
// pieces are made.
func TestTruncateInPieces(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name    string
		batches int
		bytes   int64
	}{
		{"one piece", truncateBatches, truncateBytes},
		{"two batches a piece", 2, truncateBytes},
		{"one batch a piece", 1, truncateBytes},
		{"bounded by one byte, which is still a batch a piece", truncateBatches, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := openFile(t)
			tr := newTruncation(ctx, t, s)
			inPieces(t, c.batches, c.bytes, nil)
			if _, err := s.Truncate(ctx, tr.ref, 7); err != nil {
				t.Fatalf("Truncate: %v", err)
			}
			tr.check(ctx, t, s)
		})
	}
}

// Between two pieces the log is whole, and a call that ends between two
// pieces leaves it whole: a later call goes on and finishes the work.
func TestTruncateLeavesAWholeLogBetweenPieces(t *testing.T) {
	ctx := context.Background()
	// Nine batches of one record, at offsets 0 to 8, to be truncated at 5.
	nineBatches := func(t *testing.T) (*Backend, domain.PartitionRef, int) {
		s := openFile(t)
		if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
			t.Fatalf("CreateStream: %v", err)
		}
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		one := batch(1, 1)
		for range 9 {
			if _, err := s.Append(ctx, ref, []*record.Batch{one}); err != nil {
				t.Fatalf("Append: %v", err)
			}
		}
		return s, ref, one.Size()
	}

	// The whole log, as it should be after each piece: starting at its
	// lowest batch, holding whole batches from there, and no record below.
	whole := func(t *testing.T, s *Backend, ref domain.PartitionRef, size int) domain.Watermarks {
		t.Helper()
		w, err := s.Watermarks(ctx, ref)
		if err != nil {
			t.Fatalf("Watermarks: %v", err)
		}
		data, err := s.Read(ctx, ref, w.LogStartOffset, domain.ReadLimit{MaxBytes: 1 << 20})
		if err != nil {
			t.Fatalf("Read from %d: %v", w.LogStartOffset, err)
		}
		for i, b := range data.Batches {
			if b.BaseOffset() != w.LogStartOffset+int64(i) || b.LastOffset() != b.BaseOffset() {
				t.Errorf("the log starting at %d holds a batch at %d-%d", w.LogStartOffset, b.BaseOffset(), b.LastOffset())
			}
		}
		if int64(len(data.Batches))*int64(size) != w.SizeBytes {
			t.Errorf("the log starting at %d holds %d batches and says it holds %d bytes", w.LogStartOffset, len(data.Batches), w.SizeBytes)
		}
		return w
	}

	t.Run("EachPieceLeavesAWholeLog", func(t *testing.T) {
		s, ref, size := nineBatches(t)
		var starts []int64
		// Two batches go in a piece: the log starts at 2, then at 4, then
		// at 5, where the truncation was asked to start it.
		inPieces(t, 2, truncateBytes, func() {
			starts = append(starts, whole(t, s, ref, size).LogStartOffset)
		})
		if _, err := s.Truncate(ctx, ref, 5); err != nil {
			t.Fatalf("Truncate: %v", err)
		}
		if !slices.Equal(starts, []int64{2, 4, 5}) {
			t.Errorf("the log started at %v after each piece, want 2, 4 and 5", starts)
		}
		if w := whole(t, s, ref, size); w != (domain.Watermarks{LogStartOffset: 5, LogEndOffset: 9, SizeBytes: int64(4 * size)}) {
			t.Errorf("the log ended at %+v", w)
		}
	})

	t.Run("ACallThatEndsBetweenPieces", func(t *testing.T) {
		s, ref, size := nineBatches(t)
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		// The call ends as its first piece is committed.
		inPieces(t, 2, truncateBytes, cancel)
		if _, err := s.Truncate(ctx, ref, 5); !stderrors.Is(err, context.Canceled) {
			t.Fatalf("a truncation ended by its context: err = %v, want Canceled", err)
		}
		if w := whole(t, s, ref, size); w != (domain.Watermarks{LogStartOffset: 2, LogEndOffset: 9, SizeBytes: int64(7 * size)}) {
			t.Errorf("ended between two pieces the log is %+v, want a whole log from 2", w)
		}
		// A later call goes on from there.
		truncatePieceDone = nil
		if _, err := s.Truncate(context.Background(), ref, 5); err != nil {
			t.Fatalf("Truncate again: %v", err)
		}
		if w := whole(t, s, ref, size); w != (domain.Watermarks{LogStartOffset: 5, LogEndOffset: 9, SizeBytes: int64(4 * size)}) {
			t.Errorf("the second call left the log at %+v", w)
		}
	})
}

// A compaction may run between two pieces of a truncation, and pack what is
// left into a batch that starts below the new log start and ends above it.
// The piece cuts that batch at the new log start, as the truncation cut its
// own, and takes what lies below whole: the records from the new log start on
// stay.
func TestTruncateCutsABatchCompactedAcrossTheCut(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	one := batch(1, 1)
	for range 10 {
		if _, err := s.Append(ctx, ref, []*record.Batch{one}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	// What a compaction leaves of the records from 2 on: one batch.
	b := record.NewBuilder()
	for i := range 8 {
		b.Add(int32(i), 0, nil, []byte{1}, nil)
	}
	packed := mustBuild(b).Rebased(2)
	kept, err := packed.From(6)
	if err != nil {
		t.Fatalf("cut the packed batch: %v", err)
	}

	// Two batches a piece; as the first is committed, the rest is
	// compacted across the cut.
	compacted := false
	inPieces(t, 2, truncateBytes, func() {
		if compacted {
			return
		}
		compacted = true
		if err := s.Replace(ctx, ref, 2, 10, []*record.Batch{packed}); err != nil {
			t.Errorf("compact between two pieces: %v", err)
		}
	})
	w, err := s.Truncate(ctx, ref, 6)
	if err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if w != (domain.Watermarks{LogStartOffset: 6, LogEndOffset: 10, SizeBytes: int64(kept.Size())}) {
		t.Errorf("after the truncation the log is %+v, want one from 6 to 10 of %d bytes", w, kept.Size())
	}
	data, err := s.Read(ctx, ref, 6, domain.ReadLimit{MaxBytes: 1 << 20})
	if err != nil || len(data.Batches) != 1 || data.Batches[0].BaseOffset() != 6 || data.Batches[0].Size() != kept.Size() {
		t.Fatalf("the log from 6 holds %d batches, err %v; want the cut batch", len(data.Batches), err)
	}
	if _, err := s.Read(ctx, ref, 5, domain.ReadLimit{MaxBytes: 1 << 20}); !stderrors.Is(err, errors.OffsetOutOfRange) {
		t.Errorf("a read from below the log start: err = %v, want OffsetOutOfRange", err)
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
	if _, err := s.(*Backend).catalog.writes.Exec(`update schema_migrations set checksum = 'not the migration' where version = 1`); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, path); !stderrors.Is(err, errors.Unsupported) {
		t.Fatalf("Open of a database with a changed migration = %v, want unsupported", err)
	}
}
