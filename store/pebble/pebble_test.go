package pebble

import (
	"bytes"
	"context"
	stderrors "errors"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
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

func TestConformance(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		return openDir(t)
	})
}

// openDir opens a store in a new temporary directory. The caller closes it.
func openDir(t *testing.T) *Backend {
	t.Helper()
	return mustOpen(t, filepath.Join(t.TempDir(), "stream"))
}

func mustOpen(t *testing.T, dir string) *Backend {
	t.Helper()
	s, err := Open(context.Background(), dir)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	return s.(*Backend)
}

func TestDataSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "stream")
	s := mustOpen(t, dir)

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
		t.Fatal("the Pebble backend does not hold principals")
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

	reopened := mustOpen(t, dir)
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

// A committed position that survives a reopen is still found when its
// stream is deleted, through the index by stream.
func TestCommittedPositionsAreForgottenWithTheirStreamAfterReopen(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "stream")
	s := mustOpen(t, dir)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	if _, err := s.PutGroup(ctx, store.GroupRecord{Name: "workers", State: "Empty"}, 0); err != nil {
		t.Fatalf("PutGroup: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	if failed, err := s.CommitOffsets(ctx, "workers", []store.OffsetCommit{{Partition: ref, Offset: 7}}); err != nil || failed[0] != nil {
		t.Fatalf("CommitOffsets: %v, %v", failed, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened := mustOpen(t, dir)
	t.Cleanup(func() { _ = reopened.Close() })
	if err := reopened.DeleteStream(ctx, "orders"); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	if _, err := reopened.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream again: %v", err)
	}
	got, err := reopened.FetchOffsets(ctx, "workers", nil)
	if err != nil {
		t.Fatalf("FetchOffsets: %v", err)
	}
	if len(got) != 0 {
		t.Errorf("after the stream went the group has %+v committed, want nothing", got)
	}
}

func TestParseOptions(t *testing.T) {
	defaults := defaultOptions()
	synced := defaults
	synced.sync = true
	sized := options{sync: true, cacheSize: 64 << 20, memTableSize: 1_500_000}
	cases := []struct {
		url  string
		dir  string
		want options
	}{
		{"pebble:data/riverstream", "data/riverstream", defaults},
		{"pebble:///var/lib/riverstream/stream", "/var/lib/riverstream/stream", defaults},
		{"pebble:///D:/data/stream", "D:/data/stream", defaults},
		{"pebble:D:/data/stream", "D:/data/stream", defaults},
		{"pebble:data/riverstream?sync=true", "data/riverstream", synced},
		{"pebble:data/riverstream?sync=true&cache=64MiB&memtable=1500KB", "data/riverstream", sized},
		// The unit is read without regard to case, and MB counts in
		// thousands where MiB counts in powers of two.
		{"pebble:data/riverstream?cache=8mb", "data/riverstream", options{cacheSize: 8_000_000, memTableSize: defaultMemTableSize}},
	}
	for _, c := range cases {
		t.Run(c.url, func(t *testing.T) {
			got, dir, err := parseOptions(mustParse(t, c.url))
			if err != nil {
				t.Fatalf("parseOptions: %v", err)
			}
			if dir != c.dir {
				t.Errorf("dir = %q, want %q", dir, c.dir)
			}
			if got != c.want {
				t.Errorf("options = %+v, want %+v", got, c.want)
			}
		})
	}

	for _, rawURL := range []string{
		"pebble:",
		"pebble://nowhere/stream",
		"pebble:data/stream?mode=wal",
		"pebble:data/stream?sync=maybe",
		"pebble:data/stream?cache=many",
		"pebble:data/stream?cache=0",
		"pebble:data/stream?cache=2&cache=3",
		"pebble:data/stream?cache=8QB",
	} {
		t.Run("rejects "+rawURL, func(t *testing.T) {
			if _, _, err := parseOptions(mustParse(t, rawURL)); !stderrors.Is(err, errors.InvalidArgument) {
				t.Fatalf("err = %v, want InvalidArgument", err)
			}
		})
	}
}

// A store opened to flush its commits holds the write options that do, and
// one opened with no option does not.
func TestSyncReachesTheStore(t *testing.T) {
	s, err := Factory(context.Background(), store.Options{URL: mustParse(t, "pebble:"+filepath.ToSlash(filepath.Join(t.TempDir(), "stream"))+"?sync=true&cache=1MB")})
	if err != nil {
		t.Fatalf("Factory: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	b := s.(*Backend)
	if b.writeOpts != pebble.Sync {
		t.Errorf("the store was opened with %+v, want Sync", b.writeOpts)
	}
	plain := openDir(t)
	t.Cleanup(func() { _ = plain.Close() })
	if plain.writeOpts != pebble.NoSync {
		t.Errorf("a store with no options commits with %+v, want NoSync", plain.writeOpts)
	}
}

func TestFactoryThroughTheRegistry(t *testing.T) {
	registry := store.NewRegistry()
	registry.Register(Scheme, Factory)

	s, err := registry.Open(context.Background(), "pebble:"+filepath.ToSlash(filepath.Join(t.TempDir(), "stream")))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	_, err = registry.Open(context.Background(), "pebble:data/stream?nope=1")
	if !stderrors.Is(err, errors.InvalidArgument) {
		t.Errorf("Open with a bad option: err = %v, want InvalidArgument", err)
	}
}

func TestOpenCreatesTheDirectory(t *testing.T) {
	s := mustOpen(t, filepath.Join(t.TempDir(), "data", "nested", "stream"))
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// A URL with a relative path, which is how the package documents a store
// under the working directory, keeps the store there.
func TestOpenARelativeURL(t *testing.T) {
	t.Chdir(t.TempDir())
	s, err := Factory(context.Background(), store.Options{URL: mustParse(t, "pebble:data/stream")})
	if err != nil {
		t.Fatalf("Open pebble:data/stream: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if info, err := os.Stat(filepath.Join("data", "stream")); err != nil || !info.IsDir() {
		t.Errorf("the store is not a directory under the working directory: %v", err)
	}
}

// A store is held by the process that opened it: a second open of the same
// directory is refused while the first is open, and succeeds once it is
// closed.
func TestAStoreIsHeldByOneProcess(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "stream")
	s := mustOpen(t, dir)
	_, err := Open(context.Background(), dir)
	if !stderrors.Is(err, errors.Unavailable) || !strings.Contains(err.Error(), "another process") {
		t.Fatalf("Open while held: err = %v, want Unavailable saying another process holds it", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	again := mustOpen(t, dir)
	if err := again.Close(); err != nil {
		t.Errorf("Close after reopening: %v", err)
	}
}

// Location tells of the directory the store is in, found from the working
// directory as it is when the store is opened, and of the room on its
// volume.
func TestLocation(t *testing.T) {
	locationOf := func(s store.Store) store.Location {
		t.Helper()
		l, ok := store.AsLocationStore(s)
		if !ok {
			t.Fatal("the backend says nowhere")
		}
		return l.Location()
	}
	dir := t.TempDir()
	s := mustOpen(t, filepath.Join(dir, "stream"))
	t.Cleanup(func() { _ = s.Close() })
	abs, err := filepath.Abs(filepath.Join(dir, "stream"))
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
	// store is opened, and told of as absolute from then on, wherever the
	// working directory goes after.
	t.Chdir(t.TempDir())
	rel := mustOpen(t, filepath.Join("data", "stream"))
	t.Cleanup(func() { _ = rel.Close() })
	abs, err = filepath.Abs(filepath.Join("data", "stream"))
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	if where := locationOf(rel); where.Dir != abs {
		t.Errorf("Dir = %q, want %q", where.Dir, abs)
	}
}

func TestCancelledContextIsReturnedAsItself(t *testing.T) {
	s := openDir(t)
	t.Cleanup(func() { _ = s.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// A caller tells a cancellation from a fault by the error.
	if _, err := s.ListStreams(ctx, nil); !stderrors.Is(err, context.Canceled) {
		t.Errorf("ListStreams: err = %v, want context.Canceled", err)
	}
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); !stderrors.Is(err, context.Canceled) {
		t.Errorf("CreateStream: err = %v, want context.Canceled", err)
	}
	if got, err := s.ListStreams(context.Background(), nil); err != nil || len(got) != 0 {
		t.Errorf("a cancelled create left a stream behind: %v, %v", got, err)
	}
}

// A group whose name is the start of another's is told from it, as the
// name is kept by its length before it.
func TestAGroupIsNotToldFromAnotherByItsName(t *testing.T) {
	ctx := context.Background()
	s := openDir(t)
	t.Cleanup(func() { _ = s.Close() })
	stream, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1})
	if err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	for name, offset := range map[string]int64{"a": 1, "a\x00b": 2} {
		if _, err := s.PutGroup(ctx, store.GroupRecord{Name: name, State: "Empty"}, 0); err != nil {
			t.Fatalf("PutGroup %q: %v", name, err)
		}
		if failed, err := s.CommitOffsets(ctx, name, []store.OffsetCommit{{Partition: ref, Offset: offset}}); err != nil || failed[0] != nil {
			t.Fatalf("CommitOffsets %q: %v, %v", name, failed, err)
		}
	}
	if err := s.DeleteGroup(ctx, "a"); err != nil {
		t.Fatalf("DeleteGroup: %v", err)
	}
	got, err := s.FetchOffsets(ctx, "a\x00b", []domain.PartitionRef{ref})
	if err != nil {
		t.Fatalf("FetchOffsets: %v", err)
	}
	if c := got[ref]; c.Offset != 2 {
		t.Errorf("the other group's position is %+v, want the one it committed", c)
	}
	// The index by stream knows of the one position left.
	if err := s.DeleteStream(ctx, "orders"); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	committed, err := committedTo(s.db, stream.ID)
	if err != nil {
		t.Fatalf("committedTo: %v", err)
	}
	if len(committed) != 0 {
		t.Errorf("the index of the deleted stream's positions has %+v left", committed)
	}
}

// A note that is empty is a note: it is not the group having left none.
func TestAnEmptyNoteIsANote(t *testing.T) {
	ctx := context.Background()
	s := openDir(t)
	t.Cleanup(func() { _ = s.Close() })
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	if _, err := s.PutGroup(ctx, store.GroupRecord{Name: "workers", State: "Empty"}, 0); err != nil {
		t.Fatalf("PutGroup: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	empty := ""
	if failed, err := s.CommitOffsets(ctx, "workers", []store.OffsetCommit{{Partition: ref, Offset: 1, Metadata: &empty}}); err != nil || failed[0] != nil {
		t.Fatalf("CommitOffsets: %v, %v", failed, err)
	}
	got, err := s.FetchOffsets(ctx, "workers", []domain.PartitionRef{ref})
	if err != nil {
		t.Fatalf("FetchOffsets: %v", err)
	}
	if c := got[ref]; c.Metadata == nil || *c.Metadata != "" {
		t.Errorf("the note is %v, want an empty one rather than none", c.Metadata)
	}
}

// Keys read back to what they were made of, and a range ends where the next
// one begins.
func TestKeys(t *testing.T) {
	id := domain.ID{0xff, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 0xff}
	for name, partition := range map[string]int32{"a": 3, "a\x00b": 0xff, "工作者": -1} {
		group, got, gotPartition, ok := splitOffsetKey(offsetKey(name, id, partition))
		if !ok || group != name || got != id || gotPartition != partition {
			t.Errorf("splitOffsetKey(%q) = %q, %x, %d, %t", name, group, got, gotPartition, ok)
		}
	}
	group, partition, ok := splitByStreamKey(byStreamKey(id, "a\x00b", 7))
	if !ok || group != "a\x00b" || partition != 7 {
		t.Errorf("splitByStreamKey = %q, %d, %t", group, partition, ok)
	}
	name, mechanism, ok := splitUserKey(userKey("alice", "SCRAM-SHA-256"))
	if !ok || name != "alice" || mechanism != "SCRAM-SHA-256" {
		t.Errorf("splitUserKey = %q, %q, %t", name, mechanism, ok)
	}
	for key, want := range map[int64]int64{0: 0, 5: 5, -1: -1} {
		if got, ok := offsetOf(batchAt(batchPrefix, id, 1, key)); !ok || got != want {
			t.Errorf("offsetOf(%d) = %d, %t", key, got, ok)
		}
	}

	// The end of a range starts where no key of it does, and the id whose
	// last byte is 0xff is no exception.
	for _, prefix := range [][]byte{
		{'b', 1, 2},
		{'b', 0xff, 0xff},
		append([]byte{'o'}, namePart("a")...),
	} {
		end := successor(prefix)
		if bytes.Compare(prefix, end) >= 0 {
			t.Errorf("successor(%x) = %x, which does not sort after it", prefix, end)
		}
		inside := append(append([]byte{}, prefix...), 0xff, 0xff, 0xff)
		if bytes.Compare(inside, end) >= 0 {
			t.Errorf("a key %x of the range %x is not below its end %x", inside, prefix, end)
		}
		after := successor(end)
		if bytes.Compare(after, end) <= 0 {
			t.Errorf("the range %x to %x is not followed by %x", prefix, end, after)
		}
	}
}

// Pebble's own logger is replaced: what it says of ordinary life is said at
// debug, where the broker's default says nothing, and a fault it cannot go
// on with is a panic, not the end of the process.
func TestStoreLogger(t *testing.T) {
	var lines strings.Builder
	slog.SetDefault(slog.New(slog.NewTextHandler(&lines, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil))) })

	storeLogger{}.Infof("found %d WALs", 0)
	if lines.Len() != 0 {
		t.Errorf("ordinary life is logged at info: %q", lines.String())
	}
	storeLogger{}.Errorf("disk %s is full", "sda")
	if !strings.Contains(lines.String(), "level=ERROR") || !strings.Contains(lines.String(), "pebble: disk sda is full") {
		t.Errorf("a failure is not logged as an error: %q", lines.String())
	}
	defer func() {
		if recovered := recover(); recovered != "pebble: invariant broken" {
			t.Errorf("a fault is %v, want a panic saying it", recovered)
		}
	}()
	storeLogger{}.Fatalf("invariant broken")
}

func mustParse(t *testing.T, rawURL string) *url.URL {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse %q: %v", rawURL, err)
	}
	return u
}
