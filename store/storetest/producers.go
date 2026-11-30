package storetest

import (
	"context"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

func testProducers(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()

	t.Run("AllocateProducerID", func(t *testing.T) {
		s := open(t)
		var last int64 = -1
		for range 5 {
			id, err := s.AllocateProducerID(ctx)
			wantNoError(t, err)
			if id < 0 {
				t.Fatalf("AllocateProducerID returned %d, which is negative", id)
			}
			if id <= last {
				t.Errorf("AllocateProducerID returned %d after %d: ids must increase", id, last)
			}
			last = id
		}
	})

	t.Run("Sequence", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		const producer = int64(11)

		// An idempotent producer starts at sequence 0 and continues.
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, producer, 0, 0, 3)), appendResult{base: 0, logEnd: 3})
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, producer, 0, 3, 2)), appendResult{base: 3, logEnd: 5})

		// A batch the producer sent before is not appended again, and
		// gets the offsets of its first append.
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, producer, 0, 0, 3)), appendResult{base: 0, logEnd: 5, duplicate: true})
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, producer, 0, 3, 2)), appendResult{base: 3, logEnd: 5, duplicate: true})
		if got := len(read(ctx, t, s, ref, 0).Batches); got != 2 {
			t.Errorf("a duplicated batch was appended: the log holds %d batches, want 2", got)
		}

		// A gap in the sequence is out of order.
		_, err := s.Append(ctx, ref, []*record.Batch{idempotent(t, producer, 0, 10, 1)})
		wantCode(t, err, errors.OutOfOrderSequence)

		// Five more batches fill the producer's memory of its own
		// batches, sequences 5 to 14, at offsets 5 to 14.
		for i := range 5 {
			mustAppend(ctx, t, s, ref, idempotent(t, producer, 0, int32(5+i*2), 2))
		}
		// A retry of a batch from further back is out of order...
		_, err = s.Append(ctx, ref, []*record.Batch{idempotent(t, producer, 0, 0, 3)})
		wantCode(t, err, errors.OutOfOrderSequence)
		// ...while the last five batches are still recognised, wherever
		// in them the batch lies.
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, producer, 0, 5, 2)), appendResult{base: 5, logEnd: 15, duplicate: true})
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, producer, 0, 13, 2)), appendResult{base: 13, logEnd: 15, duplicate: true})

		// A newer epoch starts the sequence over, from zero.
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, producer, 1, 0, 1)), appendResult{base: 15, logEnd: 16})
		_, err = s.Append(ctx, ref, []*record.Batch{idempotent(t, producer, 2, 7, 1)})
		wantCode(t, err, errors.OutOfOrderSequence)
		// A batch that would have continued the old epoch's sequence is
		// fenced.
		_, err = s.Append(ctx, ref, []*record.Batch{idempotent(t, producer, 0, 15, 1)})
		wantCode(t, err, errors.InvalidProducerEpoch)
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, producer, 1, 1, 1)), appendResult{base: 16, logEnd: 17})
	})

	t.Run("NewProducerStartsAtZero", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}

		_, err := s.Append(ctx, ref, []*record.Batch{idempotent(t, 1, 0, 5, 1)})
		wantCode(t, err, errors.OutOfOrderSequence)
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, 1, 0, 0, 1)), appendResult{base: 0, logEnd: 1})
	})

	t.Run("StateIsKeptPerPartitionAndProducer", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		p0 := domain.PartitionRef{Stream: "orders", Partition: 0}
		p1 := domain.PartitionRef{Stream: "orders", Partition: 1}
		mustAppend(ctx, t, s, p0, idempotent(t, 1, 0, 0, 1))
		mustAppend(ctx, t, s, p0, idempotent(t, 2, 0, 0, 1))

		// The same sequence is new on another partition, and for another
		// producer.
		checkAppend(t, mustAppend(ctx, t, s, p1, idempotent(t, 1, 0, 0, 1)), appendResult{base: 0, logEnd: 1})
		checkAppend(t, mustAppend(ctx, t, s, p1, idempotent(t, 2, 0, 0, 1)), appendResult{base: 1, logEnd: 2})
		// And a repeat is a duplicate only where the batch was appended.
		checkAppend(t, mustAppend(ctx, t, s, p0, idempotent(t, 2, 0, 0, 1)), appendResult{base: 1, logEnd: 2, duplicate: true})
	})

	t.Run("AProducerThatIsNotIdempotentRepeatsFreely", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		plain := batch(t, 1, 1)
		for i := int64(0); i < 3; i++ {
			checkAppend(t, mustAppend(ctx, t, s, ref, plain), appendResult{base: i, logEnd: i + 1})
		}
		// A batch that names a producer only by an id below zero is
		// treated the same.
		negative := record.NewBuilder().SetProducer(-2, -1, -1)
		negative.Add(0, 0, nil, []byte("v"), nil)
		checkAppend(t, mustAppend(ctx, t, s, ref, mustBuild(t, negative, 0, 0)), appendResult{base: 3, logEnd: 4})
	})

	t.Run("SeveralBatchesAppendTogetherOrNotAtAll", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}

		// Two batches that continue one another append as one.
		first := idempotent(t, 1, 0, 0, 2)
		second := idempotent(t, 1, 0, 2, 2)
		checkAppend(t, mustAppend(ctx, t, s, ref, first, second), appendResult{base: 0, logEnd: 4})

		// The first continues the sequence and the second does not:
		// neither is appended, and the first is still next in sequence.
		third := idempotent(t, 1, 0, 4, 2)
		gap := idempotent(t, 1, 0, 9, 2)
		_, err := s.Append(ctx, ref, []*record.Batch{third, gap})
		wantCode(t, err, errors.OutOfOrderSequence)
		checkAppend(t, mustAppend(ctx, t, s, ref, third), appendResult{base: 4, logEnd: 6})

		// A batch repeated within one append is a duplicate, and neither
		// copy is appended.
		repeat := idempotent(t, 1, 0, 6, 2)
		result, err := s.Append(ctx, ref, []*record.Batch{repeat, repeat})
		wantNoError(t, err)
		if !result.Duplicate {
			t.Errorf("a batch repeated within one append returned %+v, want a duplicate", result)
		}
		watermarks, err := s.Watermarks(ctx, ref)
		wantNoError(t, err)
		if watermarks.LogEndOffset != 6 {
			t.Errorf("a rejected append left records behind: log end %d, want 6", watermarks.LogEndOffset)
		}
	})

	t.Run("ReplaceForgetsTheStateOfABatchThatIsGone", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}

		// One producer's batch at offset 0, and another's at offset 1.
		early := idempotent(t, 1, 0, 0, 1)
		late := idempotent(t, 2, 0, 0, 1)
		mustAppend(ctx, t, s, ref, early)
		mustAppend(ctx, t, s, ref, late)
		checkAppend(t, mustAppend(ctx, t, s, ref, early), appendResult{base: 0, logEnd: 2, duplicate: true})
		checkAppend(t, mustAppend(ctx, t, s, ref, late), appendResult{base: 1, logEnd: 2, duplicate: true})

		// Compacting offset 0 replaces the first producer's batch, so
		// its retry is appended again rather than recognised. The second
		// producer's batch is untouched and still recognised.
		wantNoError(t, s.Replace(ctx, ref, 0, 1, []*record.Batch{oneRecordAt(t, 0, 7)}))
		checkAppend(t, mustAppend(ctx, t, s, ref, early), appendResult{base: 2, logEnd: 3})
		checkAppend(t, mustAppend(ctx, t, s, ref, late), appendResult{base: 1, logEnd: 3, duplicate: true})
	})
}
