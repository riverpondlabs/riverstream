package storetest

import (
	"context"
	stderrors "errors"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

func testConcurrency(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()

	t.Run("AppendsToOnePartition", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		const goroutines, each = 8, 25

		// Every goroutine appends its own kind of one-record batch.
		batches := make([]*record.Batch, goroutines)
		for g := range batches {
			batches[g] = batch(t, 1, byte(g))
		}
		var wg sync.WaitGroup
		failures := make(chan error, goroutines)
		for g := range goroutines {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range each {
					if _, err := s.Append(ctx, ref, []*record.Batch{batches[g]}); err != nil {
						failures <- err
						return
					}
				}
			}()
		}
		wg.Wait()
		close(failures)
		for err := range failures {
			t.Errorf("Append: %v", err)
		}

		data := read(ctx, t, s, ref, 0)
		if len(data.Batches) != goroutines*each {
			t.Fatalf("the log holds %d batches, want %d", len(data.Batches), goroutines*each)
		}
		for i, b := range data.Batches {
			if b.BaseOffset() != int64(i) || b.LastOffset() != int64(i) {
				t.Fatalf("batch %d is at offset %d, which leaves a gap or an overlap", i, b.BaseOffset())
			}
			if got := firstValue(t, b); got[0] >= goroutines {
				t.Fatalf("batch %d holds a value from no goroutine: %v", i, got)
			}
		}
		if want := (domain.Watermarks{LogEndOffset: goroutines * each, SizeBytes: sizes(data.Batches...)}); data.Watermarks != want {
			t.Errorf("watermarks = %+v, want %+v", data.Watermarks, want)
		}
	})

	t.Run("IdempotentProducers", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		const producers, each = 8, 20

		// Each producer appends its sequence in order, on its own.
		batches := make([][]*record.Batch, producers)
		for p := range batches {
			for i := range each {
				batches[p] = append(batches[p], idempotent(t, int64(p+1), 0, int32(i*2), 2))
			}
		}
		var wg sync.WaitGroup
		failures := make(chan error, producers)
		for p := range producers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, b := range batches[p] {
					if _, err := s.Append(ctx, ref, []*record.Batch{b}); err != nil {
						failures <- fmt.Errorf("producer %d: %w", p+1, err)
						return
					}
				}
			}()
		}
		wg.Wait()
		close(failures)
		for err := range failures {
			t.Errorf("Append: %v", err)
		}
		watermarks, err := s.Watermarks(ctx, ref)
		wantNoError(t, err)
		if watermarks.LogEndOffset != producers*each*2 {
			t.Errorf("the log ends at %d, want %d", watermarks.LogEndOffset, producers*each*2)
		}
	})

	t.Run("GroupVersions", func(t *testing.T) {
		s := open(t)
		const goroutines = 16

		// Every goroutine raises a counter in the group's detail by one,
		// retrying whenever another got there first. In the end the
		// counter has been raised exactly goroutines times.
		var wg sync.WaitGroup
		failures := make(chan error, goroutines)
		for range goroutines {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 100 {
					current, err := s.GetGroup(ctx, "counter")
					switch {
					case stderrors.Is(err, errors.UnknownGroup):
						_, err = s.PutGroup(ctx, store.GroupRecord{Name: "counter", State: "Stable", Detail: []byte("1")}, 0)
					case err != nil:
						failures <- err
						return
					default:
						n, convErr := strconv.Atoi(string(current.Detail))
						if convErr != nil {
							failures <- fmt.Errorf("detail %q is not a number", current.Detail)
							return
						}
						_, err = s.PutGroup(ctx, store.GroupRecord{Name: "counter", State: "Stable", Detail: []byte(strconv.Itoa(n + 1))}, current.Version)
					}
					if stderrors.Is(err, errors.Conflict) {
						continue // Someone else wrote first; read again.
					}
					if err != nil {
						failures <- err
						return
					}
					return
				}
				failures <- stderrors.New("gave up after 100 conflicts")
			}()
		}
		wg.Wait()
		close(failures)
		for err := range failures {
			t.Errorf("counter: %v", err)
		}
		got, err := s.GetGroup(ctx, "counter")
		wantNoError(t, err)
		if string(got.Detail) != strconv.Itoa(goroutines) {
			t.Errorf("the counter is %q after %d raises, want %d", got.Detail, goroutines, goroutines)
		}
	})

	t.Run("ReadsWhileAppending", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		appended := batch(t, 2, 1)

		stop := make(chan struct{})
		var wg sync.WaitGroup
		failures := make(chan error, 4)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				if _, err := s.Append(ctx, ref, []*record.Batch{appended}); err != nil {
					failures <- err
					return
				}
			}
			close(stop)
		}()
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					watermarks, err := s.Watermarks(ctx, ref)
					if err != nil {
						failures <- err
						return
					}
					// The log end only moves forward, so an offset
					// read under it is in range, or was truncated
					// from under the reader, which never happens here.
					offset := watermarks.LogEndOffset / 2
					data, err := s.Read(ctx, ref, offset, domain.ReadLimit{MaxBytes: 1 << 20})
					if err != nil {
						failures <- fmt.Errorf("reading from %d: %w", offset, err)
						return
					}
					var last int64 = -1
					for _, b := range data.Batches {
						if b.BaseOffset() <= last {
							failures <- fmt.Errorf("a batch at %d follows one that ends at %d", b.BaseOffset(), last)
							return
						}
						last = b.LastOffset()
					}
				}
			}()
		}
		wg.Wait()
		close(failures)
		for err := range failures {
			t.Errorf("while appending: %v", err)
		}
		watermarks, err := s.Watermarks(ctx, ref)
		wantNoError(t, err)
		if watermarks.LogEndOffset != 400 {
			t.Errorf("the log ends at %d, want 400", watermarks.LogEndOffset)
		}
		if got := len(read(ctx, t, s, ref, 0).Batches); got != 200 {
			t.Errorf("the log holds %d batches, want 200", got)
		}
	})
}
