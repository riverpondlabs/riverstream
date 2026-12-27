package sqlite

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

// BenchmarkAppend measures appending one-record batches to one partition.
// Each b.Loop iteration is one Append, a transaction of its own.
func BenchmarkAppend(b *testing.B) {
	s, err := Open(context.Background(), filepath.Join(b.TempDir(), "stream.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		b.Fatal(err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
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

// benchmarkLog opens a database with one partition of two hundred batches of
// ten records, at offsets 0 to 1999, and closes it with the benchmark.
func benchmarkLog(b *testing.B) (store.Store, domain.PartitionRef) {
	b.Helper()
	s, err := Open(context.Background(), filepath.Join(b.TempDir(), "stream.db"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = s.Close() })
	ctx := context.Background()
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		b.Fatal(err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	ten := batch(10, 1)
	for range 200 {
		if _, err := s.Append(ctx, ref, []*record.Batch{ten}); err != nil {
			b.Fatal(err)
		}
	}
	return s, ref
}

// BenchmarkRead measures reading batches back, from the start of the
// partition, from its middle and from near its end. A reader is some way
// into a partition as a rule, and a read from there is to cost what it
// returns: measured from the start alone, a walk past every batch before the
// one asked for did not show.
func BenchmarkRead(b *testing.B) {
	s, ref := benchmarkLog(b)
	ctx := context.Background()
	for _, c := range []struct {
		name   string
		offset int64
	}{{"from the start", 0}, {"from the middle", 1000}, {"from near the end", 1980}} {
		b.Run(c.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := s.Read(ctx, ref, c.offset, domain.ReadLimit{MaxBytes: 1 << 20}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkExtents measures reading back where the batches reach and how
// large they are, and no record: from an offset on, and back from one.
func BenchmarkExtents(b *testing.B) {
	s, ref := benchmarkLog(b)
	ctx := context.Background()
	b.Run("from an offset", func(b *testing.B) {
		for b.Loop() {
			if _, err := s.Extents(ctx, ref, 1000, 1000); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("back from an offset", func(b *testing.B) {
		for b.Loop() {
			if _, err := s.ExtentsBefore(ctx, ref, 2000, 1000); err != nil {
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
	s, err := Open(context.Background(), filepath.Join(b.TempDir(), "stream.db"))
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	if _, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
		b.Fatal(err)
	}
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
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
