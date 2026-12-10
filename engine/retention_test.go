package engine

import (
	"context"
	stderrors "errors"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
)

// tombstone is a batch of one record with a key and no value, which removes
// the record there was for the key.
func tombstone(key string) *record.Batch {
	return mustBuild(record.NewBuilder().Add(0, 0, []byte(key), nil, nil), 0, 1000)
}

// keyed returns a batch of n records with keys "k0", "k1"... and values "v0",
// "v1"..., one per record.
func keyed(n int) *record.Batch {
	return keyedBy("k", n)
}

// keyedBy is keyed with a prefix of the test's choosing for the keys.
func keyedBy(prefix string, n int) *record.Batch {
	b := record.NewBuilder()
	for i := range n {
		b.Add(int32(i), 0, []byte(fmt.Sprintf("%s%d", prefix, i)), []byte(fmt.Sprintf("v%d", i)), nil)
	}
	return mustBuild(b, 0, 1000)
}

// partitionRead reads a partition of a stream from an offset and returns what
// came of the read, an error included.
func partitionRead(ctx context.Context, t *testing.T, e *Engine, stream string, partition int32, offset int64) readPartition {
	t.Helper()
	req := FetchRequest{Streams: []FetchStream{{Name: stream, Partitions: []FetchPartition{{Partition: partition, Offset: offset, MaxBytes: 1 << 20}}}}}
	got := e.Fetch(ctx, req)
	defer got.Close()
	return readAll(ctx, t, got.Streams[0].Partitions[0])
}

// keys returns the keys of records, as strings.
func keys(records []record.Record) []string {
	out := make([]string, len(records))
	for i, r := range records {
		out[i] = string(r.Key)
	}
	return out
}

// equalInts reports whether two slices of ints are the same.
func equalInts(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestRetentionByTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, map[string]string{"retention.ms": "60000"})
		create(ctx, t, e, "forever", 1, map[string]string{"retention.ms": "-1"})
		now := time.Now()
		ago := func(d time.Duration) *record.Batch { return stamped(now.Add(-d).UnixMilli(), "k", "v") }
		produce(ctx, t, e, "orders", 0, ago(2*time.Minute), ago(30*time.Second), stamped(now.UnixMilli(), "k", "now"))
		produce(ctx, t, e, "forever", 0, ago(100*time.Hour))

		if err := e.SweepRetention(ctx); err != nil {
			t.Fatalf("SweepRetention: %v", err)
		}
		// The record of two minutes ago has expired; the others are
		// young enough to keep.
		if start, end := watermarks(ctx, t, e, "orders", 0); start != 1 || end != 3 {
			t.Errorf("after the sweep the log runs from %d to %d, want 1 to 3", start, end)
		}
		if start, _ := watermarks(ctx, t, e, "forever", 0); start != 0 {
			t.Errorf("a record of a stream that keeps them for good was removed")
		}

		// Half a minute on, the second record has expired as well.
		time.Sleep(31 * time.Second)
		if err := e.SweepRetention(ctx); err != nil {
			t.Fatalf("SweepRetention: %v", err)
		}
		if start, _ := watermarks(ctx, t, e, "orders", 0); start != 2 {
			t.Errorf("31 seconds later the log starts at %d, want 2", start)
		}
		// And half a minute after that, so has the third.
		time.Sleep(30 * time.Second)
		if err := e.SweepRetention(ctx); err != nil {
			t.Fatalf("SweepRetention: %v", err)
		}
		if start, end := watermarks(ctx, t, e, "orders", 0); start != 3 || end != 3 {
			t.Errorf("a minute later the log runs from %d to %d, want 3 to 3", start, end)
		}
	})
}

// The engine's own retention is what a stream that says nothing of its own
// keeps; a stream's retention.ms still says its own.
func TestRetentionOfTheEngine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{Retention: time.Minute})
		create(ctx, t, e, "orders", 1, nil)
		create(ctx, t, e, "own", 1, map[string]string{"retention.ms": "120000"})
		now := time.Now()
		ago := func(d time.Duration) *record.Batch { return stamped(now.Add(-d).UnixMilli(), "k", "v") }
		produce(ctx, t, e, "orders", 0, ago(2*time.Minute), ago(30*time.Second))
		produce(ctx, t, e, "own", 0, ago(90*time.Second))

		if err := e.SweepRetention(ctx); err != nil {
			t.Fatalf("SweepRetention: %v", err)
		}
		if start, end := watermarks(ctx, t, e, "orders", 0); start != 1 || end != 2 {
			t.Errorf("the engine's retention: the log runs from %d to %d, want 1 to 2", start, end)
		}
		// Ninety seconds is young enough for a stream of its own at two
		// minutes, whatever the engine says.
		if start, end := watermarks(ctx, t, e, "own", 0); start != 0 || end != 1 {
			t.Errorf("a stream's own retention was overruled: the log runs from %d to %d, want 0 to 1", start, end)
		}
	})
}

// A negative retention of the engine's keeps records for good, as a negative
// one on a stream does.
func TestTheEngineKeepsRecordsForGoodWhenItsRetentionIsNegative(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{Retention: -time.Second})
	create(ctx, t, e, "orders", 1, nil)
	produce(ctx, t, e, "orders", 0, stamped(time.Now().Add(-100*time.Hour).UnixMilli(), "k", "v"))
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	if start, end := watermarks(ctx, t, e, "orders", 0); start != 0 || end != 1 {
		t.Errorf("a record of a broker that keeps them for good was removed: the log runs from %d to %d", start, end)
	}
}

func TestRetentionBySize(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	oneBatch := one("k", "v").Size()
	create(ctx, t, e, "orders", 1, map[string]string{"retention.ms": "-1", "retention.bytes": strconv.Itoa(2 * oneBatch)})
	create(ctx, t, e, "forever", 1, map[string]string{"retention.ms": "-1", "retention.bytes": "-1"})
	for _, stream := range []string{"orders", "forever"} {
		produce(ctx, t, e, stream, 0, one("a", "1"), one("b", "2"), one("c", "3"))
	}

	// The newest two batches are the limit, so the oldest goes.
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	if start, end := watermarks(ctx, t, e, "orders", 0); start != 1 || end != 3 {
		t.Errorf("after the sweep the log runs from %d to %d, want 1 to 3", start, end)
	}
	if start, _ := watermarks(ctx, t, e, "forever", 0); start != 0 {
		t.Errorf("a record of a stream that keeps them for good was removed")
	}

	// Lowering the limit takes another batch away at the next sweep.
	lower := []domain.ConfigOp{{Name: ConfigRetentionBytes, Op: domain.ConfigSet, Value: strconv.Itoa(oneBatch)}}
	if _, err := e.AlterStreamConfig(ctx, "orders", lower); err != nil {
		t.Fatalf("AlterStreamConfig: %v", err)
	}
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	if start, _ := watermarks(ctx, t, e, "orders", 0); start != 2 {
		t.Errorf("with the limit at one batch the log starts at %d, want 2", start)
	}
}

// Retention does not take what a read still has to give. A read keeps the
// batch it is at, from where that batch starts: what lies before the batch
// goes as it would, and the rest once the read is closed.
func TestRetentionWaitsForAReadThatHasRecordsToGive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{})
		now := time.Now()
		ago := func(d time.Duration) *record.Batch { return stamped(now.Add(-d).UnixMilli(), "k", "v") }
		batch := one("k", "v").Size()
		create(ctx, t, e, "by-time", 1, map[string]string{"retention.ms": "60000"})
		// The first two records have expired, and the third is young.
		produce(ctx, t, e, "by-time", 0, ago(2*time.Minute), ago(100*time.Second), ago(time.Second))
		// A size limit of one record leaves two of the three to go.
		create(ctx, t, e, "by-size", 1, map[string]string{"retention.ms": "-1", "retention.bytes": strconv.Itoa(batch)})
		produce(ctx, t, e, "by-size", 0, one("a", "1"), one("b", "2"), one("c", "3"))
		create(ctx, t, e, "whole", 1, map[string]string{"retention.ms": "-1", "retention.bytes": strconv.Itoa(2 * batch)})
		produce(ctx, t, e, "whole", 0, one("a", "1"), one("b", "2"), one("c", "3"))

		// One read has the second record of a log to give, and what comes
		// after it; another has all there is of one.
		byTime := e.Fetch(ctx, readFrom("by-time", 0, 1))
		defer byTime.Close()
		bySize := e.Fetch(ctx, readFrom("by-size", 0, 1))
		defer bySize.Close()
		whole := e.Fetch(ctx, readFrom("whole", 0, 0))
		defer whole.Close()
		sweep := func(t *testing.T) {
			t.Helper()
			if err := e.SweepRetention(ctx); err != nil {
				t.Fatalf("SweepRetention: %v", err)
			}
		}

		sweep(t)
		// What lies before the batch a read is at has gone. The batch
		// stays, expired or over the limit as it is.
		if start, end := watermarks(ctx, t, e, "by-time", 0); start != 1 || end != 3 {
			t.Errorf("by time, the log runs from %d to %d, want 1 to 3", start, end)
		}
		if start, end := watermarks(ctx, t, e, "by-size", 0); start != 1 || end != 3 {
			t.Errorf("by size, the log runs from %d to %d, want 1 to 3", start, end)
		}
		if start, end := watermarks(ctx, t, e, "whole", 0); start != 0 || end != 3 {
			t.Errorf("a log a read has all of to give runs from %d to %d, want 0 to 3", start, end)
		}
		// And the reads give what they planned.
		checkBatches(t, "the read by time", readAll(ctx, t, byTime.Streams[0].Partitions[0]), []int64{1, 2})
		checkBatches(t, "the read by size", readAll(ctx, t, bySize.Streams[0].Partitions[0]), []int64{1, 2})
		checkBatches(t, "the read of the whole log", readAll(ctx, t, whole.Streams[0].Partitions[0]), []int64{0, 1, 2})

		byTime.Close()
		bySize.Close()
		whole.Close()
		sweep(t)
		if start, end := watermarks(ctx, t, e, "by-time", 0); start != 2 || end != 3 {
			t.Errorf("by time, the log runs from %d to %d once the read is closed, want 2 to 3", start, end)
		}
		if start, end := watermarks(ctx, t, e, "by-size", 0); start != 2 || end != 3 {
			t.Errorf("by size, the log runs from %d to %d once the read is closed, want 2 to 3", start, end)
		}
		if start, end := watermarks(ctx, t, e, "whole", 0); start != 1 || end != 3 {
			t.Errorf("the log a read had all of to give runs from %d to %d once the read is closed, want 1 to 3", start, end)
		}
	})
}

// Compaction, like retention, leaves what a read still has to give as it is.
// It rewrites what lies before the batch the read is at, and the rest at the
// next pass once the read is closed.
func TestCompactionWaitsForAReadThatHasRecordsToGive(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})
	produce(ctx, t, e, "compact", 0,
		keyed(2),        // 0: k0=v0, 1: k1=v1
		keyed(2),        // 2: k0=v0 again, 3: k1=v1 again
		tombstone("k1"), // 4: removes k1
		// 5 and 6: the active batch, with keys of its own.
		mustBuild(record.NewBuilder().Add(0, 0, []byte("k2"), []byte("v2"), nil).Add(1, 0, []byte("k3"), []byte("v3"), nil), 0, 1000),
	)
	sweep := func(t *testing.T) {
		t.Helper()
		if err := e.SweepRetention(ctx); err != nil {
			t.Fatalf("SweepRetention: %v", err)
		}
	}

	// A read has the record at 3 to give, which is in the batch at 2.
	got := e.Fetch(ctx, readFrom("compact", 0, 3))
	defer got.Close()

	// The batch before the read's has nothing anyone wants, and goes. The
	// read's batch has k1's old value, which would go too: it stays.
	sweep(t)
	if start, end := watermarks(ctx, t, e, "compact", 0); start != 2 || end != 7 {
		t.Fatalf("after compaction the log runs from %d to %d, want 2 to 7", start, end)
	}
	sweep(t)
	if start, end := watermarks(ctx, t, e, "compact", 0); start != 2 || end != 7 {
		t.Errorf("a second pass under the read moved the log to run from %d to %d, want 2 to 7 still", start, end)
	}
	// The read gives the batch it planned, whole.
	b, err := got.Streams[0].Partitions[0].Batches().Next(ctx)
	if err != nil || b.BaseOffset() != 2 || b.LastOffset() != 3 {
		t.Fatalf("the read gives %+v, err %v; want the batch from 2 to 3", b, err)
	}

	// Once the read is closed, the next pass finishes what the one under
	// it left: as much as a compaction with no read under it leaves.
	got.Close()
	sweep(t)
	records, _ := read(ctx, t, e, "compact", 0, 2)
	if got, want := offsets(records), []int64{2, 4, 5, 6}; !equalInts(got, want) {
		t.Errorf("after the read is closed the records are at %v, want %v", got, want)
	}
}

// pausedReplace is a store whose first Replace waits until it is released, so
// that a test can have a read start while a window is being rewritten.
type pausedReplace struct {
	store.Store
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *pausedReplace) Replace(ctx context.Context, ref domain.PartitionRef, from, to int64, batches []*record.Batch) error {
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return p.Store.Replace(ctx, ref, from, to, batches)
}

// A read that starts while a window is being rewritten plans after it, over
// the log as the rewrite leaves it, rather than planning the window's records
// as they were before.
func TestAReadPlansAfterARewriteInFlight(t *testing.T) {
	ctx := context.Background()
	paused := &pausedReplace{Store: mem.New(), entered: make(chan struct{}), release: make(chan struct{})}
	e, err := New(Config{}, paused)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})
	produce(ctx, t, e, "compact", 0,
		keyed(2), // 0: k0, 1: k1
		mustBuild(record.NewBuilder().Add(0, 0, []byte("k0"), []byte("v0 again"), nil).Add(1, 0, []byte("k2"), []byte("v2"), nil), 0, 1000), // 2: k0 again, 3: k2
		keyedBy("k3", 2), // 4 and 5: the active batch
	)

	swept := make(chan error, 1)
	go func() { swept <- e.SweepRetention(ctx) }()
	<-paused.entered

	fetched := make(chan *Fetched, 1)
	go func() { fetched <- e.Fetch(ctx, readFrom("compact", 0, 1)) }()
	select {
	case got := <-fetched:
		got.Close()
		t.Fatal("a read planned while a window was being rewritten")
	case <-time.After(50 * time.Millisecond):
	}

	close(paused.release)
	if err := <-swept; err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	got := <-fetched
	defer got.Close()
	p := got.Streams[0].Partitions[0]
	if p.Err != nil {
		t.Fatalf("the read under the rewrite: %v", p.Err)
	}
	if _, err := p.Batches().ReadAll(ctx); err != nil {
		t.Errorf("the read gives what the rewritten log holds: %v", err)
	}
}

func TestCompaction(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})
	produce(ctx, t, e, "compact", 0,
		keyed(2),        // 0: k0=v0, 1: k1=v1
		keyed(2),        // 2: k0=v0 again, 3: k1=v1 again
		tombstone("k1"), // 4: removes k1
		// 5 and 6: the active batch, with keys of its own.
		mustBuild(record.NewBuilder().Add(0, 0, []byte("k2"), []byte("v2"), nil).Add(1, 0, []byte("k3"), []byte("v3"), nil), 0, 1000),
	)

	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	// Before the active batch, only the latest record for a key survives,
	// and keeps its offset: k0's second record and k1's tombstone. The
	// active batch is not touched.
	if start, end := watermarks(ctx, t, e, "compact", 0); start != 2 || end != 7 {
		t.Errorf("after compaction the log runs from %d to %d, want 2 to 7", start, end)
	}
	records, _ := read(ctx, t, e, "compact", 0, 2)
	if got, want := offsets(records), []int64{2, 4, 5, 6}; !equalInts(got, want) {
		t.Fatalf("after compaction the records are at %v, want %v", got, want)
	}
	if got, want := keys(records), []string{"k0", "k1", "k2", "k3"}; !equalStrings(got, want) {
		t.Errorf("after compaction the keys are %v, want %v", got, want)
	}
	if got := string(records[0].Value); got != "v0" {
		t.Errorf("the surviving k0 record holds %q, want v0", got)
	}
	if got := records[1].Value; got != nil {
		t.Errorf("the tombstone came back with a value %q", got)
	}
	if below := partitionRead(ctx, t, e, "compact", 0, 0); !stderrors.Is(below.Err, errors.OffsetOutOfRange) {
		t.Errorf("a read from 0 gives %v, want OffsetOutOfRange: the log starts at 2", below.Err)
	}

	// A second pass finds nothing more to do.
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	if start, _ := watermarks(ctx, t, e, "compact", 0); start != 2 {
		t.Errorf("a second pass moved the log start to %d", start)
	}
}

func TestCompactionPacksSurvivorsIntoBatches(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})
	const different = compactBatchRecords + 200
	// Two records for every key, each in a batch of its own, and a last
	// batch with a key of its own, which is the active batch.
	for i := range 2 * different {
		produce(ctx, t, e, "compact", 0, one(fmt.Sprintf("k%d", i%different), fmt.Sprintf("v%d", i)))
	}
	produce(ctx, t, e, "compact", 0, one("k-last", "last"))

	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	// The first record of every key has a later one, and goes. What is
	// left before the active batch is one record per key, in as many
	// batches as it takes: two for this many records.
	if start, end := watermarks(ctx, t, e, "compact", 0); start != different || end != 2*different+1 {
		t.Fatalf("after compaction the log runs from %d to %d, want %d to %d", start, end, different, 2*different+1)
	}
	records, fp := read(ctx, t, e, "compact", 0, different)
	if len(records) != different+1 || len(fp.Batches) != 3 {
		t.Fatalf("after compaction there are %d records in %d batches, want %d in 3", len(records), len(fp.Batches), different+1)
	}
	for i, r := range records[:different] {
		if want := fmt.Sprintf("k%d", i); string(r.Key) != want {
			t.Fatalf("record %d has key %q, want %q", i, r.Key, want)
		}
	}
	if got := string(records[different].Value); got != "last" {
		t.Errorf("the active batch's record holds %q, want last", got)
	}
}

func TestCompactionLeavesWhatIsAlreadyCompact(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})

	// One batch, whatever is in it, is never cleaned.
	produce(ctx, t, e, "compact", 0, keyed(3))
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	if records, fp := read(ctx, t, e, "compact", 0, 0); len(fp.Batches) != 1 || !equalStrings(values(records), []string{"v0", "v1", "v2"}) {
		t.Errorf("a log of one batch was changed: %v in %d batches", values(records), len(fp.Batches))
	}

	// Nor is one where every record before the active batch is the latest
	// for its key.
	produce(ctx, t, e, "compact", 0, keyedBy("x", 3))
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	if start, _ := watermarks(ctx, t, e, "compact", 0); start != 0 {
		t.Errorf("a log with nothing to compact was rewritten: it starts at %d", start)
	}
}

func TestRunMaintenance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		e, _ := newEngine(t, Config{MaintenanceInterval: time.Hour})
		create(ctx, t, e, "orders", 1, map[string]string{"retention.ms": "10000"})
		produce(ctx, t, e, "orders", 0, stamped(time.Now().UnixMilli(), "k", "v"))

		done := make(chan error, 1)
		go func() { done <- e.RunMaintenance(ctx) }()
		// The first pass runs at once, and finds the record young enough.
		synctest.Wait()
		if start, _ := watermarks(ctx, t, e, "orders", 0); start != 0 {
			t.Fatalf("a record of a moment ago was removed at start")
		}
		// An hour later the next pass finds it expired.
		time.Sleep(time.Hour)
		synctest.Wait()
		if start, end := watermarks(ctx, t, e, "orders", 0); start != 1 || end != 1 {
			t.Errorf("an hour later the log runs from %d to %d, want 1 to 1", start, end)
		}
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunMaintenance returned %v, want nil when the context ends", err)
		}
	})
}

// TestCompactionAcrossWindows has a compaction that reads the log in more
// than one window keep the latest record of a key whose older ones are in an
// earlier window, and drop the older ones: the index of keys is built over
// the whole log, not a window at a time.
func TestCompactionAcrossWindows(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})

	// Batches of records, every key written twice: once early and once
	// late, with the late ones far enough after the early ones that the
	// two land in different windows.
	const keys = 8
	var early, late []*record.Batch
	for i := range keys {
		early = append(early, one(fmt.Sprintf("k%d", i), "old"))
	}
	for i := range keys {
		late = append(late, one(fmt.Sprintf("k%d", i), "new"))
	}
	produce(ctx, t, e, "compact", 0, early...)
	produce(ctx, t, e, "compact", 0, late...)
	// The active batch, which is never cleaned.
	produce(ctx, t, e, "compact", 0, one("k-active", "active"))

	// A window that holds two batches, so that the pass over the log is
	// split many times over.
	defer func(was int) { compactReadBytes = was }(compactReadBytes)
	compactReadBytes = 2*one("k", "v").Size() + 1

	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	records, _ := read(ctx, t, e, "compact", 0, keys)
	// Every early record is dropped, and every late one kept, with its
	// offset: the index was built over the whole log.
	if got, want := offsets(records), []int64{keys, keys + 1, keys + 2, keys + 3, keys + 4, keys + 5, keys + 6, keys + 7, 2 * keys}; !equalInts(got, want) {
		t.Fatalf("after compaction the records are at %v, want %v", got, want)
	}
	for i, r := range records[:keys] {
		if got := string(r.Value); got != "new" {
			t.Errorf("record %d holds %q, want the late value new", i, got)
		}
	}
	if got := string(records[keys].Value); got != "active" {
		t.Errorf("the active batch's record holds %q, want active", got)
	}
}

// TestRetentionBySizeAcrossWindows has a size retention that walks the log
// back in more than one window keep the newest records that fit, as one walk
// of the whole log does, and read no record to do it: the whole log used to
// be read for its records, every pass, to learn where its tail begins.
func TestRetentionBySizeAcrossWindows(t *testing.T) {
	ctx := context.Background()
	s := &countingStore{Store: mem.New()}
	e, err := New(Config{}, s)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	batch := one("k", "v")
	create(ctx, t, e, "sized", 1, map[string]string{
		"retention.ms":    "-1",
		"retention.bytes": strconv.FormatInt(int64(3*batch.Size()), 10),
	})

	var batches []*record.Batch
	for i := range 10 {
		batches = append(batches, one(fmt.Sprintf("k%d", i), "v"))
	}
	produce(ctx, t, e, "sized", 0, batches...)

	// A window that holds two batches, so that the walk back is split
	// many times over.
	defer func(was int) { extentWindow = was }(extentWindow)
	extentWindow = 2

	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	// The limit is three of the measuring batch, but each stored batch
	// is a byte larger, with its longer key: two of them fit, and the
	// eight before them are gone.
	if start, end := watermarks(ctx, t, e, "sized", 0); start != 8 || end != 10 {
		t.Errorf("after retention the log runs from %d to %d, want 8 to 10", start, end)
	}
	if read := s.bytes.Load(); read != 0 {
		t.Errorf("retention by size read %d bytes of records to learn where the log's tail begins", read)
	}
}

// A compaction pass reads the whole partition, so a partition is compacted
// again only once it has taken as many records as the last pass left it. The
// pass used to run every time, and read the partition twice to find nothing
// to do.
func TestCompactionWaitsForRecordsToCompact(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})
	// An older and a newer record for a key, and an active batch after
	// them: the first pass drops the older one.
	produce(ctx, t, e, "compact", 0, one("k", "old"), one("k", "new"), one("a", "active"))

	// held is every record the log holds, read from where it starts.
	held := func(t *testing.T) []record.Record {
		t.Helper()
		start, _ := watermarks(ctx, t, e, "compact", 0)
		records, _ := read(ctx, t, e, "compact", 0, start)
		return records
	}
	sweep := func(t *testing.T) {
		t.Helper()
		if err := e.SweepRetention(ctx); err != nil {
			t.Fatalf("SweepRetention: %v", err)
		}
	}

	sweep(t)
	if got := offsets(held(t)); !equalInts(got, []int64{1, 2}) {
		t.Fatalf("after the first pass the records are at %v, want 1 and 2", got)
	}

	// Another record for the key. The partition has grown by a third,
	// which is less than half of it: the pass leaves the partition alone,
	// and the key's earlier record is there still.
	produce(ctx, t, e, "compact", 0, one("k", "newer"))
	sweep(t)
	if got := offsets(held(t)); !equalInts(got, []int64{1, 2, 3}) {
		t.Errorf("after a pass that had too little to do the records are at %v, want 1, 2 and 3", got)
	}

	// One record more is half of the partition: the pass runs, and drops
	// the key's earlier record.
	produce(ctx, t, e, "compact", 0, one("b", "active"))
	sweep(t)
	if got := offsets(held(t)); !equalInts(got, []int64{2, 3, 4}) {
		t.Errorf("after a pass that had enough to do the records are at %v, want 2, 3 and 4", got)
	}
}

// A stream made anew under a name is compacted as one compaction has never
// seen, wherever compaction left the old one: it is not made to wait for the
// records the old one had.
func TestCompactionForgetsAStreamThatIsGone(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})
	var old []*record.Batch
	for i := range 4 {
		old = append(old, one("k", fmt.Sprintf("old%d", i)))
	}
	old = append(old, one("last", "old"))
	produce(ctx, t, e, "compact", 0, old...)
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}

	// Deleted behind the engine's back, and made again: its partitions are
	// not where compaction left them.
	if err := e.store.DeleteStream(ctx, "compact"); err != nil {
		t.Fatalf("delete behind the engine's back: %v", err)
	}
	create(ctx, t, e, "compact", 1, map[string]string{"cleanup.policy": "compact"})
	// Eight batches, the first two for one key: the first is not the
	// latest of it.
	var anew []*record.Batch
	anew = append(anew, one("k", "first"), one("k", "second"))
	for i := range 6 {
		anew = append(anew, one(fmt.Sprintf("n%d", i), "new"))
	}
	produce(ctx, t, e, "compact", 0, anew...)
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	if start, end := watermarks(ctx, t, e, "compact", 0); start != 1 || end != 8 {
		t.Errorf("after the stream was made again the log runs from %d to %d, want 1 to 8", start, end)
	}
}

// A retention limit smaller than the newest batch does not remove the active
// batch: a reader always has the newest records to make progress from.
func TestRetentionKeepsTheActiveBatch(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, map[string]string{"retention.ms": "-1", "retention.bytes": "1"})
	produce(ctx, t, e, "orders", 0, one("a", "1"))
	if err := e.SweepRetention(ctx); err != nil {
		t.Fatalf("SweepRetention: %v", err)
	}
	if start, end := watermarks(ctx, t, e, "orders", 0); start != 0 || end != 1 {
		t.Errorf("after a sweep with a one-byte limit the log runs from %d to %d, want 0 to 1", start, end)
	}
}

// The maintenance loop's last pass is visible to the operations endpoint.
func TestMaintenanceStats(t *testing.T) {
	e, _ := newEngine(t, Config{})
	e.sweep(context.Background())
	got := e.Maintenance()
	if got.Runs != 1 || got.Failures != 0 || got.LastRun.IsZero() {
		t.Errorf("Maintenance = %+v, want one successful run with a time", got)
	}
}
