// Package storetest is the suite of tests that a storage backend must pass.
//
// It states every rule of the storage port as a test, so the port's contract
// lives here rather than in prose. A backend runs the suite against itself:
//
//	func TestConformance(t *testing.T) {
//		storetest.Run(t, func(*testing.T) store.Store {
//			return mem.New()
//		})
//	}
//
// The factory returns a new, empty backend for every test. A backend that
// needs to create a file should have the factory create it under
// t.TempDir(), so that each test starts from nothing and its files are
// removed afterwards.
package storetest

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

// Factory returns a new, empty backend.
type Factory func(t *testing.T) store.Store

// Run runs the whole suite against backends from the factory.
func Run(t *testing.T, factory Factory) {
	t.Helper()

	// open returns a backend for one test, closed when the test ends.
	open := func(t *testing.T) store.Store {
		t.Helper()
		s := factory(t)
		t.Cleanup(func() { _ = s.Close() })
		return s
	}

	t.Run("Streams", func(t *testing.T) { testStreams(t, open) })
	t.Run("Log", func(t *testing.T) { testLog(t, open) })
	t.Run("Producers", func(t *testing.T) { testProducers(t, open) })
	t.Run("Groups", func(t *testing.T) { testGroups(t, open) })
	t.Run("Offsets", func(t *testing.T) { testOffsets(t, open) })
	t.Run("Principals", func(t *testing.T) { testPrincipals(t, open) })
	t.Run("Meta", func(t *testing.T) { testMeta(t, open) })
	t.Run("Vacuum", func(t *testing.T) { testVacuum(t, open) })
	t.Run("Close", func(t *testing.T) { testClose(t, open) })
	t.Run("Concurrency", func(t *testing.T) { testConcurrency(t, open) })
}

// batch returns a batch of n records whose values are fill, repeated. Its
// records are one millisecond apart from 1000 on.
func batch(t *testing.T, n int, fill byte) *record.Batch {
	t.Helper()
	return batchAt(t, 1000, n, fill)
}

// batchAt is batch with the records starting at a timestamp.
func batchAt(t *testing.T, firstTimestamp int64, n int, fill byte) *record.Batch {
	t.Helper()
	b := record.NewBuilder()
	value := bytes.Repeat([]byte{fill}, 10)
	for i := range n {
		b.Add(int32(i), int64(i), nil, value, nil)
	}
	return mustBuild(t, b, 0, firstTimestamp)
}

func mustBuild(t *testing.T, b *record.Builder, base, ts int64) *record.Batch {
	t.Helper()
	result, err := b.Build(base, ts)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return result
}

// idempotent returns a batch of n records from an idempotent producer.
func idempotent(t *testing.T, producerID int64, epoch int16, sequence int32, n int) *record.Batch {
	t.Helper()
	b := record.NewBuilder().SetProducer(producerID, epoch, sequence)
	for i := range n {
		b.Add(int32(i), int64(i), nil, []byte("v"), nil)
	}
	return mustBuild(t, b, 0, 1000)
}

// mustAppend appends batches and returns the result.
func mustAppend(ctx context.Context, t *testing.T, s store.Store, ref domain.PartitionRef, batches ...*record.Batch) domain.AppendResult {
	t.Helper()
	result, err := s.Append(ctx, ref, batches)
	if err != nil {
		t.Fatalf("Append to %v: %v", ref, err)
	}
	return result
}

// offsets returns the base offset of every batch in data.
func offsets(data domain.PartitionData) []int64 {
	out := make([]int64, len(data.Batches))
	for i, b := range data.Batches {
		out[i] = b.BaseOffset()
	}
	return out
}

// extents returns where each batch reaches and how large it is, as the
// batches were built.
func extents(batches ...*record.Batch) []domain.BatchExtent {
	out := make([]domain.BatchExtent, len(batches))
	for i, b := range batches {
		out[i] = domain.BatchExtent{First: b.BaseOffset(), Last: b.LastOffset(), Size: b.Size()}
	}
	return out
}

// wantCode fails unless err carries the code, which is passed as one of the
// errs codes: wantCode(t, err, errors.UnknownStream).
func wantCode(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want a %s error", err, want)
	}
}

// wantNoError fails if err is set.
func wantNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// create returns a stream with three partitions.
func create(ctx context.Context, t *testing.T, s store.Store, name string, config map[string]string) domain.Stream {
	t.Helper()
	stream, err := s.CreateStream(ctx, domain.NewStream{Name: name, Partitions: 3, Config: config})
	wantNoError(t, err)
	return stream
}

// read reads a partition without a byte limit.
func read(ctx context.Context, t *testing.T, s store.Store, ref domain.PartitionRef, offset int64) domain.PartitionData {
	t.Helper()
	data, err := s.Read(ctx, ref, offset, domain.ReadLimit{MaxBytes: 1 << 30})
	wantNoError(t, err)
	return data
}

// appendResult is what Append returned: the base offset, the log end offset,
// and whether the batch was a duplicate.
type appendResult struct {
	base      int64
	logEnd    int64
	duplicate bool
}

func checkAppend(t *testing.T, got domain.AppendResult, want appendResult) {
	t.Helper()
	if got.BaseOffset != want.base || got.LogEndOffset != want.logEnd || got.Duplicate != want.duplicate {
		t.Errorf("Append returned base %d, log end %d, duplicate %t; want %d, %d, %t", got.BaseOffset, got.LogEndOffset, got.Duplicate, want.base, want.logEnd, want.duplicate)
	}
}
