package pebble

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/record"
)

// openBench opens a store with a stream of one partition, and closes it
// when the benchmark ends.
func openBench(b *testing.B) (*Backend, domain.PartitionRef) {
	b.Helper()
	s, err := open(context.Background(), filepath.Join(b.TempDir(), "stream"), defaultOptions())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = s.Close() })
	if _, err := s.CreateStream(context.Background(), domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		b.Fatal(err)
	}
	return s, domain.PartitionRef{Stream: "orders", Partition: 0}
}

// BenchmarkAppend measures appending one-record batches to one partition.
// Each b.Loop iteration is one Append, a batch of writes of its own.
func BenchmarkAppend(b *testing.B) {
	s, ref := openBench(b)
	ctx := context.Background()
	one := batch(1, 1)
	ten := batch(10, 1)

	b.Run("one record", func(b *testing.B) {
		for b.Loop() {
			if _, err := s.Append(ctx, ref, []*record.Batch{one}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("ten records", func(b *testing.B) {
		for b.Loop() {
			if _, err := s.Append(ctx, ref, []*record.Batch{ten}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkRead measures reading 100 batches of ten records back.
func BenchmarkRead(b *testing.B) {
	s, ref := openBench(b)
	ctx := context.Background()
	ten := batch(10, 1)
	for range 100 {
		if _, err := s.Append(ctx, ref, []*record.Batch{ten}); err != nil {
			b.Fatal(err)
		}
	}
	for b.Loop() {
		if _, err := s.Read(ctx, ref, 0, domain.ReadLimit{MaxBytes: 1 << 20}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkExtents measures reading back where the batches reach and how
// large they are, and no record: from an offset on, and back from one.
func BenchmarkExtents(b *testing.B) {
	s, ref := openBench(b)
	ctx := context.Background()
	ten := batch(10, 1)
	for range 100 {
		if _, err := s.Append(ctx, ref, []*record.Batch{ten}); err != nil {
			b.Fatal(err)
		}
	}
	b.Run("from an offset", func(b *testing.B) {
		for b.Loop() {
			if _, err := s.Extents(ctx, ref, 500, 1000); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("back from an offset", func(b *testing.B) {
		for b.Loop() {
			if _, err := s.ExtentsBefore(ctx, ref, 1000, 1000); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkReadDeep measures reading one batch at the end of a log of a
// hundred thousand, which is where a read that scans the log from its start
// shows.
func BenchmarkReadDeep(b *testing.B) {
	const depth = 100_000
	s, ref := openBench(b)
	ctx := context.Background()
	one := batch(1, 1)
	for range depth {
		if _, err := s.Append(ctx, ref, []*record.Batch{one}); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for b.Loop() {
		if _, err := s.Read(ctx, ref, depth-1, domain.ReadLimit{MaxBytes: 1 << 20}); err != nil {
			b.Fatal(err)
		}
	}
}
