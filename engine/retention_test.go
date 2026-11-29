package engine

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverpondlabs/riverstream/errs"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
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
func partitionRead(ctx context.Context, e *Engine, stream string, partition int32, offset int64) FetchedPartition {
	req := FetchRequest{Streams: []FetchStream{{Name: stream, Partitions: []FetchPartition{{Partition: partition, Offset: offset, MaxBytes: 1 << 20}}}}}
	return e.Fetch(ctx, req)[0].Partitions[0]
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
	lower := []store.ConfigOp{{Name: ConfigRetentionBytes, Op: store.ConfigSet, Value: strconv.Itoa(oneBatch)}}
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
	if below := partitionRead(ctx, e, "compact", 0, 0); !errors.Is(below.Err, errs.OffsetOutOfRange) {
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
