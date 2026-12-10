package engine

import (
	"context"
	stderrors "errors"
	"io"
	"runtime"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
)

// readPartition is what a test reads of a fetched partition: the partition,
// and every batch it had to give, had at once.
type readPartition struct {
	FetchedPartition
	Batches []*record.Batch
}

// readAll has every batch a fetched partition has to give, before the read
// that gave them is closed.
func readAll(ctx context.Context, t *testing.T, p FetchedPartition) readPartition {
	t.Helper()
	out := readPartition{FetchedPartition: p}
	if r := p.Batches(); r != nil {
		batches, err := r.ReadAll(ctx)
		if err != nil {
			t.Fatalf("batches of partition %d: %v", p.Partition, err)
		}
		out.Batches = batches
	}
	return out
}

// fetch reads without waiting and returns every partition that was asked
// for, stream by stream.
func fetch(ctx context.Context, t *testing.T, e *Engine, req FetchRequest) []readPartition {
	t.Helper()
	got := e.Fetch(ctx, req)
	defer got.Close()
	var out []readPartition
	for _, s := range got.Streams {
		for _, p := range s.Partitions {
			out = append(out, readAll(ctx, t, p))
		}
	}
	return out
}

// readOrders is a read of the stream "orders": partition i from the offset
// at place i of offsets, each with all the room it could want.
func readOrders(offsets ...int64) FetchRequest {
	var partitions []FetchPartition
	for i, offset := range offsets {
		partitions = append(partitions, FetchPartition{Partition: int32(i), Offset: offset, MaxBytes: 1 << 20})
	}
	return FetchRequest{MaxBytes: 1 << 20, Streams: []FetchStream{{Name: "orders", Partitions: partitions}}}
}

// readFrom is a read of one partition of a stream from an offset, with all
// the room it could want.
func readFrom(stream string, partition int32, offset int64) FetchRequest {
	return FetchRequest{Streams: []FetchStream{{Name: stream, Partitions: []FetchPartition{{Partition: partition, Offset: offset, MaxBytes: 1 << 20}}}}}
}

// appendOne appends one record to a partition of a stream, and fails the test
// if it is not taken.
func appendOne(ctx context.Context, t *testing.T, e *Engine, stream string, partition int32, key, value string) {
	t.Helper()
	produce(ctx, t, e, stream, partition, one(key, value))
}

// appendRecord appends one record to a partition of a stream. It is for a
// goroutine, which cannot fail the test itself; the test sees a failed append
// as a read that does not return what it expected.
func appendRecord(ctx context.Context, e *Engine, stream string, partition int32, key, value string) {
	e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: stream, Partitions: []ProducePartition{{Partition: partition, Batches: []*record.Batch{one(key, value)}}}}}})
}

// batchOffsets returns the base offset of every batch read.
func batchOffsets(p readPartition) []int64 {
	var out []int64
	for _, b := range p.Batches {
		out = append(out, b.BaseOffset())
	}
	return out
}

// checkBatches fails unless a partition was read without error and holds
// batches at the offsets wanted.
func checkBatches(t *testing.T, what string, got readPartition, want []int64) {
	t.Helper()
	if got.Err != nil || !slices.Equal(batchOffsets(got), want) {
		t.Errorf("%s: batches at %v, err %v; want %v", what, batchOffsets(got), got.Err, want)
	}
}

func TestFetchReturnsWhatIsThere(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 2, nil)
	// One batch of three records on partition 0, and one of one on 1.
	produce(ctx, t, e, "orders", 0, keyed(3))
	appendOne(ctx, t, e, "orders", 1, "d", "4")

	got := fetch(ctx, t, e, readOrders(0, 0))
	checkBatches(t, "partition 0", got[0], []int64{0})
	// The watermarks come with the records, and without transactions the
	// last stable offset is the log end offset.
	if got[0].LogStartOffset != 0 || got[0].LogEndOffset != 3 || got[0].LastStableOffset != 3 {
		t.Errorf("partition 0 has watermarks %+v, want a log from 0 to 3", got[0])
	}
	if records, _ := read(ctx, t, e, "orders", 0, 0); !equalStrings(values(records), []string{"v0", "v1", "v2"}) {
		t.Errorf("partition 0 holds %v", values(records))
	}
	checkBatches(t, "partition 1", got[1], []int64{0})
	if got[1].LogEndOffset != 1 {
		t.Errorf("partition 1 ends at %d, want 1", got[1].LogEndOffset)
	}

	// A read from inside a batch gets the batch whole, and a read from the
	// log end is empty but says where the log is.
	got = fetch(ctx, t, e, readOrders(1))
	checkBatches(t, "a read from inside the batch, which comes back whole", got[0], []int64{0})
	got = fetch(ctx, t, e, readOrders(3))
	checkBatches(t, "a read from the log end", got[0], nil)
	if got[0].LogStartOffset != 0 || got[0].LogEndOffset != 3 {
		t.Errorf("a read from the log end reports watermarks %+v", got[0])
	}
	// An offset outside the log is an error for its partition.
	for _, offset := range []int64{-1, 4} {
		if got := fetch(ctx, t, e, readOrders(offset))[0]; !stderrors.Is(got.Err, errors.OffsetOutOfRange) {
			t.Errorf("a read from %d: err = %v, want OffsetOutOfRange", offset, got.Err)
		}
	}
}

func TestFetchBudget(t *testing.T) {
	ctx := context.Background()
	// Every batch of one short key and value is the same size.
	batchSize := int32(one("a", "1").Size())

	// ofTheRequest runs the bounds of a request's budget on the engine.
	ofTheRequest := func(t *testing.T, e *Engine) {
		create(ctx, t, e, "orders", 2, nil)
		produce(ctx, t, e, "orders", 0, one("a", "1"), one("b", "2"), one("c", "3"))
		appendOne(ctx, t, e, "orders", 1, "d", "4")

		cases := []struct {
			name   string
			bytes  int32
			wantP0 []int64
			wantP1 []int64
		}{
			{"plenty", 1 << 20, []int64{0, 1, 2}, []int64{0}},
			{"nothing, which leaves the bound to the engine", 0, []int64{0, 1, 2}, []int64{0}},
			{"less than a batch, which still brings the first", 1, []int64{0}, nil},
			{"room for two of the first partition's batches", 2 * batchSize, []int64{0, 1}, nil},
			{"room for the first partition alone", 3 * batchSize, []int64{0, 1, 2}, nil},
			{"room for a later partition", 4 * batchSize, []int64{0, 1, 2}, []int64{0}},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				req := readOrders(0, 0)
				req.MaxBytes = c.bytes
				got := fetch(ctx, t, e, req)
				checkBatches(t, "partition 0", got[0], c.wantP0)
				checkBatches(t, "partition 1", got[1], c.wantP1)
				// A partition left out still says where its log is.
				if got[1].LogEndOffset != 1 {
					t.Errorf("partition 1 reports log end %d, want 1", got[1].LogEndOffset)
				}
			})
		}
	}

	t.Run("OfTheRequest", func(t *testing.T) {
		e, _ := newEngine(t, Config{})
		ofTheRequest(t, e)
	})

	// What a fetch reads is worked out a window of batches at a time. A
	// window of one splits the work at every batch, and gives the same.
	t.Run("OfTheRequestAcrossWindows", func(t *testing.T) {
		e, _ := newEngine(t, Config{})
		defer func(was int) { extentWindow = was }(extentWindow)
		extentWindow = 1
		ofTheRequest(t, e)
	})

	t.Run("OfAPartition", func(t *testing.T) {
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, nil)
		produce(ctx, t, e, "orders", 0, one("a", "1"), one("b", "2"), one("c", "3"))

		cases := []struct {
			name  string
			bytes int32
			want  []int64
		}{
			{"nothing", 0, []int64{0}},
			{"one byte", 1, []int64{0}},
			{"a byte short of a batch", batchSize - 1, []int64{0}},
			{"a batch", batchSize, []int64{0}},
			{"a byte past a batch", batchSize + 1, []int64{0}},
			{"two batches", 2 * batchSize, []int64{0, 1}},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				req := readOrders(0)
				req.Streams[0].Partitions[0].MaxBytes = c.bytes
				got := fetch(ctx, t, e, req)[0]
				checkBatches(t, "the partition", got, c.want)
			})
		}
	})

	t.Run("OfTheEngine", func(t *testing.T) {
		// Whatever a read asks for, the engine gives it no more than its
		// own limit.
		e, _ := newEngine(t, Config{MaxFetchBytes: int(batchSize)})
		create(ctx, t, e, "orders", 2, nil)
		produce(ctx, t, e, "orders", 0, one("a", "1"), one("b", "2"))
		appendOne(ctx, t, e, "orders", 1, "c", "3")

		req := readOrders(0, 0)
		req.MaxBytes = 1 << 30
		got := fetch(ctx, t, e, req)
		// The first batch comes back whole however little room there
		// is, and nothing more fits in the engine's one batch.
		checkBatches(t, "the first partition, whose first batch comes back whole", got[0], []int64{0})
		checkBatches(t, "the second, which is over the engine's limit", got[1], nil)
	})
}

// countingStore is a store that counts what the engine reads of it.
type countingStore struct {
	store.Store
	reads         atomic.Int64
	bytes         atomic.Int64
	extents, look atomic.Int64
	// most is the largest amount of records one Read returned.
	most atomic.Int64
}

func (s *countingStore) Read(ctx context.Context, ref domain.PartitionRef, offset int64, limit domain.ReadLimit) (domain.PartitionData, error) {
	s.reads.Add(1)
	data, err := s.Store.Read(ctx, ref, offset, limit)
	var size int64
	for _, b := range data.Batches {
		size += int64(b.Size())
	}
	s.bytes.Add(size)
	s.most.Store(max(s.most.Load(), size))
	return data, err
}

func (s *countingStore) Extents(ctx context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error) {
	s.extents.Add(1)
	return s.Store.Extents(ctx, ref, offset, limit)
}

func (s *countingStore) WatermarksMany(ctx context.Context, refs []domain.PartitionRef) ([]domain.PartitionWatermark, error) {
	s.look.Add(1)
	return s.Store.WatermarksMany(ctx, refs)
}

// A fetch reads from the store what it gives back. Every partition used to be
// read for all the client asked of it, and what did not fit in the fetch's
// bound was let go afterwards, having been read and held.
func TestFetchReadsWhatItGivesBack(t *testing.T) {
	ctx := context.Background()
	s := &countingStore{Store: mem.New()}
	e, err := New(Config{}, s)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	create(ctx, t, e, "orders", 12, nil)
	// Four batches behind on every partition.
	for p := int32(0); p < 12; p++ {
		produce(ctx, t, e, "orders", p, one("a", "1"), one("b", "2"), one("c", "3"), one("d", "4"))
	}
	batch := one("a", "1").Size()

	// Room for six batches: the first partition takes its four, the second
	// takes two, and the other ten are not read for what they hold.
	req := readOrders(make([]int64, 12)...)
	req.MaxBytes = int32(6 * batch)
	got := fetch(ctx, t, e, req)
	checkBatches(t, "partition 0", got[0], []int64{0, 1, 2, 3})
	checkBatches(t, "partition 1", got[1], []int64{0, 1})
	for _, p := range got[2:] {
		checkBatches(t, "a partition the fetch had no room for", p, nil)
		if p.LogEndOffset != 4 {
			t.Errorf("a partition left out reports log end %d, want 4", p.LogEndOffset)
		}
	}
	if read := s.bytes.Load(); read != int64(6*batch) {
		t.Errorf("the fetch read %d bytes of the store to give back %d", read, 6*batch)
	}
	if s.reads.Load() != 2 {
		t.Errorf("the fetch read %d partitions to give back two", s.reads.Load())
	}
}

// A partition whose offset is at the end of its log is not read: where its
// log is, is its whole answer, and where every partition's log is costs one
// look. A round on partitions with nothing to read used to read each of them.
func TestFetchDoesNotReadAPartitionWithNothingToRead(t *testing.T) {
	ctx := context.Background()
	s := &countingStore{Store: mem.New()}
	e, err := New(Config{}, s)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	create(ctx, t, e, "orders", 50, nil)
	req := readOrders(make([]int64, 50)...)

	got := fetch(ctx, t, e, req)
	for _, p := range got {
		if p.Err != nil || p.LogStartOffset != 0 || p.LogEndOffset != 0 || len(p.Batches) != 0 {
			t.Errorf("an empty partition came back as %+v", p)
		}
	}
	if s.reads.Load() != 0 || s.extents.Load() != 0 {
		t.Errorf("a fetch with nothing to read read %d partitions and the extents of %d", s.reads.Load(), s.extents.Load())
	}
	if s.look.Load() != 1 {
		t.Errorf("a fetch looked %d times for where its partitions' logs are, want once", s.look.Load())
	}

	// With a record on one partition, that one alone is read for it, and
	// the others still say where they are.
	appendOne(ctx, t, e, "orders", 7, "d", "4")
	s.reads.Store(0)
	s.extents.Store(0)
	got = fetch(ctx, t, e, req)
	checkBatches(t, "the partition with a record", got[7], []int64{0})
	if s.reads.Load() != 1 || s.extents.Load() != 1 {
		t.Errorf("a fetch for one record read %d partitions and the extents of %d, want one each", s.reads.Load(), s.extents.Load())
	}
	for i, p := range got {
		if i == 7 {
			continue
		}
		if p.Err != nil || p.LogEndOffset != 0 || len(p.Batches) != 0 {
			t.Errorf("an empty partition came back as %+v", p)
		}
	}
}

func TestFetchReportsAPartitionItCannotRead(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, nil)

	results := fetch(ctx, t, e, FetchRequest{Streams: []FetchStream{
		{Name: "orders", Partitions: []FetchPartition{{Partition: 0, Offset: 0}, {Partition: 7, Offset: 0}}},
		{Name: "missing", Partitions: []FetchPartition{{Partition: 0, Offset: 0}}},
	}})
	if p := results[0]; p.Err != nil || p.LogEndOffset != 0 {
		t.Errorf("partition 0 = %+v, err %v; want an empty, healthy partition", p, p.Err)
	}
	if p := results[1]; !stderrors.Is(p.Err, errors.UnknownPartition) {
		t.Errorf("a missing partition: err = %v, want UnknownPartition", p.Err)
	}
	if p := results[2]; !stderrors.Is(p.Err, errors.UnknownStream) {
		t.Errorf("a missing stream: err = %v, want UnknownStream", p.Err)
	}
}

func TestFetchDoesNotWaitWhenItHasWhatItWasAskedFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, nil)
		appendOne(ctx, t, e, "orders", 0, "a", "1")

		start := time.Now()
		got := fetch(ctx, t, e, readOrders(0))[0]
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("a read with nothing to wait for took %v", elapsed)
		}
		checkBatches(t, "the read", got, []int64{0})
	})
}

func TestFetchWaitsForRecords(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, nil)
		go func() {
			time.Sleep(time.Second)
			appendRecord(ctx, e, "orders", 0, "k", "v")
		}()

		start := time.Now()
		req := readOrders(0)
		req.MaxWait = 5 * time.Second
		got := fetch(ctx, t, e, req)[0]
		// The read is woken by the records rather than waiting them out.
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Errorf("the read returned after %v, want a second, when the records arrived", elapsed)
		}
		checkBatches(t, "the read", got, []int64{0})
		// Let the producer's goroutine run to its end, as a bubble must
		// hold no goroutine when it closes.
		synctest.Wait()
	})
}

func TestFetchWaitsForMinBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, nil)
		appendOne(ctx, t, e, "orders", 0, "a", "1")
		size := one("a", "1").Size()
		go func() {
			time.Sleep(time.Second)
			appendRecord(ctx, e, "orders", 0, "b", "2")
			time.Sleep(time.Second)
			appendRecord(ctx, e, "orders", 0, "c", "3")
		}()

		start := time.Now()
		req := readOrders(0)
		req.MaxWait, req.MinBytes = 10*time.Second, int32(3*size)
		got := fetch(ctx, t, e, req)[0]
		// Two batches are not three, so the read waits for the third.
		if elapsed := time.Since(start); elapsed != 2*time.Second {
			t.Errorf("the read returned after %v, want two seconds, once it had the bytes it was asked for", elapsed)
		}
		checkBatches(t, "the read", got, []int64{0, 1, 2})
		synctest.Wait()
	})
}

func TestFetchGivesUpAtMaxWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, nil)
		appendOne(ctx, t, e, "orders", 0, "a", "1")

		start := time.Now()
		req := readOrders(0)
		req.MaxWait, req.MinBytes = 3*time.Second, 1<<20
		got := fetch(ctx, t, e, req)[0]
		if elapsed := time.Since(start); elapsed != 3*time.Second {
			t.Errorf("the read returned after %v, want three seconds", elapsed)
		}
		// It still returns what there is.
		checkBatches(t, "the read", got, []int64{0})
	})
}

func TestFetchCapsTheWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{MaxFetchWait: 2 * time.Second})
		create(ctx, t, e, "orders", 1, nil)

		start := time.Now()
		req := readOrders(0)
		req.MaxWait, req.MinBytes = time.Hour, 1
		got := fetch(ctx, t, e, req)[0]
		if elapsed := time.Since(start); elapsed != 2*time.Second {
			t.Errorf("the read waited %v, want the engine's two seconds", elapsed)
		}
		checkBatches(t, "the read", got, nil)
	})
}

func TestFetchStopsWhenTheContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, nil)
		go func() {
			time.Sleep(time.Second)
			cancel()
		}()

		start := time.Now()
		req := readOrders(0)
		req.MaxWait = 10 * time.Second
		fetch(ctx, t, e, req)
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Errorf("the read returned after %v, want a second, when the context ended", elapsed)
		}
		synctest.Wait()
	})
}

func TestFetchReturnsAtOnceWhenAPartitionCannotBeRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, nil)

		start := time.Now()
		req := FetchRequest{MaxWait: 5 * time.Second, MinBytes: 1, Streams: []FetchStream{{Name: "orders", Partitions: []FetchPartition{
			{Partition: 0, Offset: 0}, {Partition: 7, Offset: 0},
		}}}}
		got := fetch(ctx, t, e, req)
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("the read waited %v for a partition it could not read", elapsed)
		}
		if got[0].Err != nil || !stderrors.Is(got[1].Err, errors.UnknownPartition) {
			t.Errorf("the read returned %+v and %+v", got[0], got[1])
		}
	})
}

// A read has the records it has to give from the log a window at a time, as
// it gives them out. What it gives is the same wherever the seams between the
// windows fall, and it has no more of the log in hand at once than a window.
func TestFetchGivesTheSameAcrossWindows(t *testing.T) {
	ctx := context.Background()
	// Twenty batches of one record each, a byte or two different in size,
	// so that the seams between the windows fall at different places in
	// them.
	const batches = 20
	makeLog := func(t *testing.T, e *Engine) {
		t.Helper()
		create(ctx, t, e, "orders", 2, nil)
		for i := range batches {
			appendOne(ctx, t, e, "orders", 0, "k", strconv.Itoa(i))
			appendOne(ctx, t, e, "orders", 1, "k", strconv.Itoa(i))
		}
	}
	want := make([]int64, batches)
	for i := range want {
		want[i] = int64(i)
	}

	// The answer read a window at a time is the answer read at once.
	whole0, _ := newEngine(t, Config{})
	makeLog(t, whole0)
	atOnce := fetch(ctx, t, whole0, readOrders(0, 0))
	batch := one("k", "0").Size()
	for _, c := range []struct {
		name   string
		window int
	}{
		{"a byte, which is less than a batch", 1},
		{"a byte short of a batch", batch - 1},
		{"a byte past a batch", batch + 1},
		{"three batches", 3 * batch},
		{"five batches and a seam", 5*batch + 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := &countingStore{Store: mem.New()}
			e, err := New(Config{}, s)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer func(was int) { fetchWindow = was }(fetchWindow)
			fetchWindow = c.window
			makeLog(t, e)

			got := e.Fetch(ctx, readOrders(0, 0))
			defer got.Close()
			whole, reads := 0, 0
			for i := range got.Streams {
				p := &got.Streams[i].Partitions[0]
				// The first partition is had a batch at a time, and
				// the second a window at a time.
				had := readPartition{FetchedPartition: *p}
				if i == 0 {
					had = readAll(ctx, t, *p)
				} else {
					r := p.Batches()
					for {
						window, err := r.NextWindow(ctx)
						if err == io.EOF {
							break
						}
						if err != nil {
							t.Fatalf("a window of partition %d: %v", i, err)
						}
						had.Batches = append(had.Batches, window...)
					}
				}
				checkBatches(t, "partition", had, want)
				var sizes []int
				for _, b := range atOnce[i].Batches {
					sizes = append(sizes, b.Size())
				}
				if p.Bytes != sum(sizes) {
					t.Errorf("the partition says it gives %d bytes, want %d", p.Bytes, sum(sizes))
				}
				whole += p.Bytes
				reads += windows(sizes, c.window)
			}
			if s.bytes.Load() != int64(whole) {
				t.Errorf("the read had %d bytes of the log to give %d", s.bytes.Load(), whole)
			}
			if s.reads.Load() != int64(reads) {
				t.Errorf("the read had the log %d times, want %d windows", s.reads.Load(), reads)
			}
			if s.most.Load() > int64(max(c.window, batch+2)) {
				t.Errorf("the read had %d bytes of the log in hand at once, want a window of %d at the most", s.most.Load(), c.window)
			}
		})
	}
}

// windows is how many reads of window bytes at the most give the batches of
// the sizes, the first batch of a read whole however large it is.
func windows(sizes []int, window int) int {
	n, size := 0, 0
	for _, s := range sizes {
		if size > 0 && size+s > window {
			n, size = n+1, 0
		}
		size += s
	}
	if size > 0 {
		n++
	}
	return n
}

func sum(ints []int) int {
	var n int
	for _, i := range ints {
		n += i
	}
	return n
}

// What a read has to give is kept where it is from before it is planned until
// the read is closed: no longer, and not for a partition with nothing to give.
func TestAReadHoldsWhatItHasToGiveUntilItIsClosed(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 3, nil)
	appendOne(ctx, t, e, "orders", 0, "a", "1")
	produce(ctx, t, e, "orders", 1, one("b", "2"), one("c", "3"))
	held := func(p int32) (int64, bool) {
		return e.fetches.lowest(domain.PartitionRef{Stream: "orders", Partition: p})
	}

	// Partition 0 is asked from its log end, and 2 holds nothing: neither
	// keeps anything. A read from inside partition 1's log keeps it, from
	// the offset it is at.
	got := e.Fetch(ctx, readOrders(1, 1, 0))
	if at, ok := held(1); !ok || at != 1 {
		t.Errorf("a read with a batch to give holds partition 1 at %d (held: %t), want at 1", at, ok)
	}
	for _, p := range []int32{0, 2} {
		if at, ok := held(p); ok {
			t.Errorf("a partition with nothing to give is held at %d", at)
		}
	}
	got.Close()
	got.Close()
	if at, ok := held(1); ok {
		t.Errorf("a closed read still holds partition 1 at %d", at)
	}

	// A partition the read had no room for gives nothing, and so keeps
	// nothing.
	req := readOrders(0, 0)
	req.MaxBytes = 1
	got = e.Fetch(ctx, req)
	if at, ok := held(0); !ok || at != 0 {
		t.Errorf("the partition that gives its first batch holds it at %d (held: %t), want at 0", at, ok)
	}
	if at, ok := held(1); ok {
		t.Errorf("a partition left out for want of room keeps its records at %d", at)
	}
	got.Close()

	// An answer dropped without being closed does not keep its records
	// for good.
	func() { _ = e.Fetch(ctx, readOrders(0)) }()
	for range 1000 {
		runtime.GC()
		if _, ok := held(0); !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("an answer that was dropped still keeps its records")
}

// A read that waits for records plans again at every wake. What a round
// planned is kept while the read waits on it, and let go when the next round
// has planned again: what is kept at the end is what the last round has to
// give, once.
func TestAReadThatWaitsKeepsWhatItsLastRoundPlanned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		e, _ := newEngine(t, Config{})
		create(ctx, t, e, "orders", 1, nil)
		appendOne(ctx, t, e, "orders", 0, "a", "1")
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		held := func() (int64, bool) { return e.fetches.lowest(ref) }

		size := one("a", "1").Size()
		req := readOrders(0)
		req.MaxWait, req.MinBytes = 10*time.Second, int32(3*size)
		done := make(chan *Fetched, 1)
		go func() { done <- e.Fetch(ctx, req) }()
		synctest.Wait()
		if at, ok := held(); !ok || at != 0 {
			t.Fatalf("a read waiting on a round of one batch keeps partition at %d (kept: %t), want at 0", at, ok)
		}
		appendRecord(ctx, e, "orders", 0, "b", "2")
		synctest.Wait()
		if at, ok := held(); !ok || at != 0 {
			t.Fatalf("a read waiting on a round of two batches keeps partition at %d (kept: %t), want at 0", at, ok)
		}
		appendRecord(ctx, e, "orders", 0, "c", "3")
		synctest.Wait()
		got := <-done
		defer got.Close()
		checkBatches(t, "the read", readAll(ctx, t, got.Streams[0].Partitions[0]), []int64{0, 1, 2})
		if n := len(e.fetches.at[ref]); n != 1 {
			t.Errorf("the read keeps partition 0 %d times over, want once", n)
		}
		got.Close()
		if at, ok := held(); ok {
			t.Errorf("a closed read still keeps partition 0 at %d", at)
		}
	})
}

// What a read has to give is kept where it is, so only a log changed behind
// the engine's back, as another process working on the backend would change
// it, changes under a read. A read whose log is not as it planned fails,
// rather than give other than what it worked out to.
func TestAReadFailsWhenTheLogIsChangedUnderIt(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 2, nil)
	produce(ctx, t, e, "orders", 0, one("a", "1"), one("b", "2"), one("c", "3"))
	produce(ctx, t, e, "orders", 1, one("d", "1"), one("e", "2"), one("f", "3"))
	got := e.Fetch(ctx, readOrders(0, 0))
	defer got.Close()

	// Deleted from under the read: nothing is where it planned.
	if _, err := e.store.Truncate(ctx, domain.PartitionRef{Stream: "orders", Partition: 0}, 3); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	if _, err := got.Streams[0].Partitions[0].Batches().Next(ctx); !stderrors.Is(err, errors.OffsetOutOfRange) {
		t.Errorf("a read whose records were deleted from under it gives err %v, want OffsetOutOfRange", err)
	}

	// Rewritten under the read: what is there adds up to other than what
	// was planned.
	b := record.NewBuilder().Add(0, 0, []byte("a"), []byte("a much longer value"), nil).Add(1, 0, []byte("b"), []byte("2"), nil).Add(2, 0, []byte("c"), []byte("3"), nil)
	if err := e.store.Replace(ctx, domain.PartitionRef{Stream: "orders", Partition: 1}, 0, 3, []*record.Batch{mustBuild(b, 0, 1000)}); err != nil {
		t.Fatalf("Replace: %v", err)
	}
	err := error(nil)
	for r := got.Streams[0].Partitions[1].Batches(); err == nil; {
		_, err = r.Next(ctx)
	}
	if !stderrors.Is(err, errors.Conflict) {
		t.Errorf("a read whose records were rewritten from under it gives err %v, want Conflict", err)
	}
}
