package sqlite

import (
	"context"
	stderrors "errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// countOpens has a test told each time a stream's file is opened, and gives
// how many were opened.
func countOpens(t *testing.T) *atomic.Int64 {
	t.Helper()
	var opens atomic.Int64
	logMade = func() { opens.Add(1) }
	t.Cleanup(func() { logMade = nil })
	return &opens
}

func TestALogIsAskedOfItsFileOnce(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 3}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	refs := []domain.PartitionRef{{Stream: "orders", Partition: 0}, {Stream: "orders", Partition: 2}}
	opens := countOpens(t)

	// A stream nothing was appended to: its file is made to be read, once,
	// and every look after that is answered from what was read.
	for range 5 {
		told, err := s.WatermarksMany(ctx, refs)
		if err != nil {
			t.Fatalf("WatermarksMany: %v", err)
		}
		for _, one := range told {
			if one.Err != nil || one.Watermarks != (domain.Watermarks{}) {
				t.Errorf("WatermarksMany told %+v, %v of %+v; want an empty log and no error", one.Watermarks, one.Err, one.Ref)
			}
		}
	}
	if w, err := s.Watermarks(ctx, refs[1]); err != nil || w != (domain.Watermarks{}) {
		t.Errorf("Watermarks told %+v, %v; want an empty log and no error", w, err)
	}
	if got := opens.Load(); got != 1 {
		t.Errorf("the stream's file was opened %d times for six looks at it, want once", got)
	}

	// The pool closes the file, as it does when more streams are asked for
	// than it keeps open. A look opens nothing still: nothing was written
	// since the file was read.
	s.logs.opt.maxOpenStreams = 0
	s.logs.tidy()
	if _, err := s.WatermarksMany(ctx, refs); err != nil {
		t.Fatalf("WatermarksMany with the file closed: %v", err)
	}
	if w, err := s.Watermarks(ctx, refs[0]); err != nil || w != (domain.Watermarks{}) {
		t.Errorf("Watermarks told %+v, %v with the file closed; want an empty log and no error", w, err)
	}
	if got := opens.Load(); got != 1 {
		t.Errorf("the stream's file was opened %d times for looks after it was closed, want none: nothing was written since it was read", got)
	}

	// The pool keeps files open again, as a storage does: an append opens
	// the file and writes it, so that what was remembered is stale, and the
	// next look reads the file, which is open as the append left it.
	s.logs.opt.maxOpenStreams = s.opt.maxOpenStreams
	appended := batch(2, 1)
	if _, err := s.Append(ctx, refs[0], []*record.Batch{appended}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	told, err := s.WatermarksMany(ctx, refs)
	if err != nil {
		t.Fatalf("WatermarksMany after an append: %v", err)
	}
	if want := (domain.Watermarks{LogEndOffset: 2, SizeBytes: int64(appended.Size())}); told[0].Err != nil || told[0].Watermarks != want {
		t.Errorf("after the append the partition is told of as %+v, %v; want %+v", told[0].Watermarks, told[0].Err, want)
	}
	if told[1].Err != nil || told[1].Watermarks != (domain.Watermarks{}) {
		t.Errorf("after an append to another partition the partition is told of as %+v, %v; want an empty log", told[1].Watermarks, told[1].Err)
	}
	if got := opens.Load(); got != 2 {
		t.Errorf("the stream's file was opened %d times in all, want twice: once to be read and once to be appended to", got)
	}
}

func TestWhatIsRememberedOfALogIsWhatItsFileHolds(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 2}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	untouched := domain.PartitionRef{Stream: "orders", Partition: 1}
	for _, b := range []*record.Batch{batch(3, 1), batch(3, 2), batch(3, 3)} {
		if _, err := s.Append(ctx, ref, []*record.Batch{b}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if _, err := s.Append(ctx, untouched, []*record.Batch{batch(1, 4)}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	// repacked holds the records 4 and 5 over again, as a compaction would
	// write them, in another size than they had.
	repacked, err := record.NewBuilder().Add(0, 0, nil, []byte("four"), nil).Add(1, 0, nil, []byte("five"), nil).Build(4, 1000)
	if err != nil {
		t.Fatal(err)
	}

	steps := []struct {
		name string
		do   func() error
	}{
		{"after the appends", func() error { return nil }},
		{"after a truncation", func() error { _, err := s.Truncate(ctx, ref, 4); return err }},
		{"after a replacement", func() error { return s.Replace(ctx, ref, 4, 6, []*record.Batch{repacked}) }},
	}
	for _, step := range steps {
		if err := step.do(); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		for _, p := range []domain.PartitionRef{ref, untouched} {
			// What the file holds, read on its own.
			db, done, err := s.log(ctx, p, true)
			if err != nil {
				t.Fatalf("%s: holding the stream's file: %v", step.name, err)
			}
			hold, err := watermarks(ctx, db, p)
			done()
			if err != nil {
				t.Fatalf("%s: reading the stream's file: %v", step.name, err)
			}
			if got, err := s.Watermarks(ctx, p); err != nil || got != hold {
				t.Errorf("%s: Watermarks told %+v, %v of partition %d; the file holds %+v", step.name, got, err, p.Partition, hold)
			}
			told, err := s.WatermarksMany(ctx, []domain.PartitionRef{untouched, p, ref})
			if err != nil {
				t.Fatalf("%s: WatermarksMany: %v", step.name, err)
			}
			if told[1].Err != nil || told[1].Watermarks != hold {
				t.Errorf("%s: WatermarksMany told %+v, %v of partition %d; the file holds %+v", step.name, told[1].Watermarks, told[1].Err, p.Partition, hold)
			}
		}
	}
}

func TestLooksAtALogKeepUpWithWhatIsAppendedToIt(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	const appends = 300

	// While the appends go on, looks come in from the side: each of them
	// tells of a log that is never shorter than it told of before, and never
	// longer than what was appended.
	var looking sync.WaitGroup
	stop := make(chan struct{})
	for range 3 {
		looking.Add(1)
		go func() {
			defer looking.Done()
			var seen int64
			for {
				select {
				case <-stop:
					return
				default:
				}
				w, err := s.Watermarks(ctx, ref)
				if err != nil {
					t.Errorf("Watermarks: %v", err)
					return
				}
				if w.LogEndOffset < seen || w.LogEndOffset > appends {
					t.Errorf("a look told of a log that ends at %d after one that ends at %d, with %d appends at most", w.LogEndOffset, seen, appends)
					return
				}
				seen = w.LogEndOffset
			}
		}()
	}

	// Once an append is done, a look tells of it.
	one := batch(1, 1)
	for i := 1; i <= appends; i++ {
		if _, err := s.Append(ctx, ref, []*record.Batch{one}); err != nil {
			t.Errorf("Append %d: %v", i, err)
			break
		}
		if w, err := s.Watermarks(ctx, ref); err != nil || w.LogEndOffset != int64(i) {
			t.Errorf("after append %d: Watermarks told %+v, %v; want the log to end at %d", i, w, err, i)
			break
		}
	}
	close(stop)
	looking.Wait()

	want := domain.Watermarks{LogEndOffset: appends, SizeBytes: int64(appends) * int64(one.Size())}
	if w, err := s.Watermarks(ctx, ref); err != nil || w != want {
		t.Errorf("Watermarks told %+v, %v at the end; want %+v", w, err, want)
	}
}

func TestADeletedStreamIsAskedOfTheCatalogAgain(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 3}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	third := domain.PartitionRef{Stream: "orders", Partition: 2}
	if w, err := s.Watermarks(ctx, third); err != nil || w != (domain.Watermarks{}) {
		t.Fatalf("Watermarks told %+v, %v; want an empty log and no error", w, err)
	}

	if err := s.DeleteStream(ctx, "orders"); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	if _, err := s.Watermarks(ctx, third); !stderrors.Is(err, errors.UnknownStream) {
		t.Errorf("Watermarks on a deleted stream: err = %v, want UnknownStream", err)
	}
	told, err := s.WatermarksMany(ctx, []domain.PartitionRef{third})
	if err != nil || len(told) != 1 || !stderrors.Is(told[0].Err, errors.UnknownStream) {
		t.Errorf("WatermarksMany on a deleted stream: %+v, %v; want UnknownStream in its place", told, err)
	}

	// A stream made since with the same name is another stream.
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		t.Fatalf("CreateStream again: %v", err)
	}
	if _, err := s.Watermarks(ctx, third); !stderrors.Is(err, errors.UnknownPartition) {
		t.Errorf("Watermarks on partition 2 of a stream of one partition: err = %v, want UnknownPartition", err)
	}
	first := domain.PartitionRef{Stream: "orders", Partition: 0}
	if w, err := s.Watermarks(ctx, first); err != nil || w != (domain.Watermarks{}) {
		t.Errorf("Watermarks on the new stream told %+v, %v; want an empty log and no error", w, err)
	}
}

func TestANameThatIsNoStreamsIsNotRemembered(t *testing.T) {
	ctx := context.Background()
	s := openFile(t)
	ref := domain.PartitionRef{Stream: "nothing", Partition: 0}
	for range 3 {
		if _, err := s.Watermarks(ctx, ref); !stderrors.Is(err, errors.UnknownStream) {
			t.Fatalf("Watermarks on a stream that is not there: err = %v, want UnknownStream", err)
		}
		s.marks.mu.RLock()
		_, held := s.marks.streams[ref.Stream]
		s.marks.mu.RUnlock()
		if held {
			t.Fatalf("the backend remembers the name %q, which is no stream's", ref.Stream)
		}
	}

	// A stream made since under that name is found.
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: ref.Stream, Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
	if w, err := s.Watermarks(ctx, ref); err != nil || w != (domain.Watermarks{}) {
		t.Errorf("Watermarks on a stream made since told %+v, %v; want an empty log and no error", w, err)
	}
}
