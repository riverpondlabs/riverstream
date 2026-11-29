package sqlite

import (
	"context"
	"github.com/riverpondlabs/riverstream/domain"
	"path/filepath"
	"testing"

	"github.com/riverpondlabs/riverstream/record"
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

// BenchmarkRead measures reading 100 batches of ten records back.
func BenchmarkRead(b *testing.B) {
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
