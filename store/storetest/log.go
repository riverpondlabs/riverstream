package storetest

import (
	"bytes"
	"context"
	"slices"
	"strconv"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

// oneRecordAt returns a batch of one record at an offset, as compaction
// builds it.
func oneRecordAt(t *testing.T, offset int64, value byte) *record.Batch {
	t.Helper()
	return mustBuild(t, record.NewBuilder().Add(0, 0, nil, []byte{value}, nil), offset, 1000)
}

// sizes returns the encoded sizes of the batches added up.
func sizes(batches ...*record.Batch) int64 {
	var total int64
	for _, b := range batches {
		total += int64(b.Size())
	}
	return total
}

func testLog(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()

	t.Run("AppendAndReadBack", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		b1, b2, b3 := batch(t, 3, 1), batch(t, 2, 2), batch(t, 4, 3)
		original := bytes.Clone(b1.Bytes())

		checkAppend(t, mustAppend(ctx, t, s, ref, b1), appendResult{base: 0, logEnd: 3})
		checkAppend(t, mustAppend(ctx, t, s, ref, b2), appendResult{base: 3, logEnd: 5})
		checkAppend(t, mustAppend(ctx, t, s, ref, b3), appendResult{base: 5, logEnd: 9})

		// The offsets are assigned to copies: the caller's batches are
		// as they were.
		if b1.BaseOffset() != 0 || !bytes.Equal(b1.Bytes(), original) {
			t.Error("Append moved the caller's batch to the offset it assigned")
		}

		data := read(ctx, t, s, ref, 0)
		if got, want := offsets(data), []int64{0, 3, 5}; !slices.Equal(got, want) {
			t.Fatalf("Read returned batches at %v, want %v", got, want)
		}
		for i, fill := range []byte{1, 2, 3} {
			if got := firstValue(t, data.Batches[i]); len(got) != 10 || got[0] != fill {
				t.Errorf("batch %d holds %v, want ten %ds", i, got, fill)
			}
		}
		records, err := data.Batches[1].Records()
		wantNoError(t, err)
		if len(records) != 2 || records[0].Offset != 3 || records[1].Offset != 4 || records[0].Timestamp != 1000 {
			t.Errorf("the second batch's records are %+v, want offsets 3 and 4 from timestamp 1000", records)
		}

		want := domain.Watermarks{LogStartOffset: 0, LogEndOffset: 9, SizeBytes: sizes(b1, b2, b3)}
		if data.Watermarks != want {
			t.Errorf("Read returned watermarks %+v, want %+v", data.Watermarks, want)
		}
		watermarks, err := s.Watermarks(ctx, ref)
		wantNoError(t, err)
		if watermarks != want {
			t.Errorf("Watermarks = %+v, want %+v", watermarks, want)
		}
	})

	t.Run("WatermarksMany", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		mustAppend(ctx, t, s, domain.PartitionRef{Stream: "orders", Partition: 0}, batch(t, 2, 1))
		refs := []domain.PartitionRef{
			{Stream: "orders", Partition: 0},
			{Stream: "orders", Partition: 1},
			{Stream: "orders", Partition: 0},
			{Stream: "missing", Partition: 0},
		}
		told, err := s.WatermarksMany(ctx, refs)
		wantNoError(t, err)
		if len(told) != len(refs) {
			t.Fatalf("WatermarksMany returned %d partitions, want %d", len(told), len(refs))
		}
		if told[0].Err != nil || told[0].Watermarks.LogEndOffset != 2 ||
			told[1].Err != nil || told[1].Watermarks != (domain.Watermarks{}) ||
			told[2].Err != nil || told[2].Watermarks.LogEndOffset != 2 {
			t.Errorf("the known partitions are %+v", told)
		}
		wantCode(t, told[3].Err, errors.UnknownStream)
	})

	// A batch is parsed from a buffer that the caller goes on to reuse:
	// what was appended is what was parsed, not what the buffer says later.
	t.Run("AppendKeepsWhatWasParsed", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		built := batch(t, 3, 7)
		buffer := bytes.Clone(built.Bytes())
		parsed, err := record.Parse(buffer)
		wantNoError(t, err)

		mustAppend(ctx, t, s, ref, parsed)
		for i := range buffer {
			buffer[i] = 0xff
		}

		data := read(ctx, t, s, ref, 0)
		if len(data.Batches) != 1 || !bytes.Equal(data.Batches[0].Bytes(), built.Bytes()) {
			t.Error("the appended batch changed with the buffer it was parsed from")
		}
	})

	t.Run("PartitionsCountIndependently", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		p0, p2 := domain.PartitionRef{Stream: "orders", Partition: 0}, domain.PartitionRef{Stream: "orders", Partition: 2}
		mustAppend(ctx, t, s, p0, batch(t, 3, 1))
		checkAppend(t, mustAppend(ctx, t, s, p2, batch(t, 1, 2)), appendResult{base: 0, logEnd: 1})
		checkAppend(t, mustAppend(ctx, t, s, p2, batch(t, 2, 2)), appendResult{base: 1, logEnd: 3})

		if got := len(read(ctx, t, s, p0, 0).Batches); got != 1 {
			t.Errorf("partition 0 holds %d batches, want 1", got)
		}
		data := read(ctx, t, s, p2, 0)
		if got, want := offsets(data), []int64{0, 1}; !slices.Equal(got, want) || data.LogEndOffset != 3 {
			t.Errorf("partition 2 holds batches at %v with log end %d, want %v and 3", got, data.LogEndOffset, want)
		}
		watermarks, err := s.Watermarks(ctx, domain.PartitionRef{Stream: "orders", Partition: 1})
		wantNoError(t, err)
		if watermarks != (domain.Watermarks{}) {
			t.Errorf("partition 1 has watermarks %+v, want all zero", watermarks)
		}
	})

	t.Run("AppendSeveralBatchesAtOnce", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		b1, b2 := batch(t, 3, 1), batch(t, 2, 2)

		checkAppend(t, mustAppend(ctx, t, s, ref, b1, b2), appendResult{base: 0, logEnd: 5})
		data := read(ctx, t, s, ref, 0)
		if got, want := offsets(data), []int64{0, 3}; !slices.Equal(got, want) {
			t.Errorf("batches at %v, want %v", got, want)
		}
		if got := firstValue(t, data.Batches[1]); got[0] != 2 {
			t.Error("the second batch stored is not the caller's second batch")
		}

		// Appending nothing changes nothing.
		checkAppend(t, mustAppend(ctx, t, s, ref), appendResult{base: 5, logEnd: 5})
		if got := len(read(ctx, t, s, ref, 0).Batches); got != 2 {
			t.Errorf("appending nothing left %d batches, want 2", got)
		}
	})

	t.Run("ReadStartsWhereAsked", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		mustAppend(ctx, t, s, ref, batch(t, 3, 1))
		mustAppend(ctx, t, s, ref, batch(t, 2, 2))
		mustAppend(ctx, t, s, ref, batch(t, 4, 3))

		cases := []struct {
			name   string
			offset int64
			want   []int64
		}{
			{"the log start", 0, []int64{0, 3, 5}},
			{"inside the first batch, which is returned whole", 2, []int64{0, 3, 5}},
			{"the start of the second batch", 3, []int64{3, 5}},
			{"inside the second batch", 4, []int64{3, 5}},
			{"the start of the last batch", 5, []int64{5}},
			{"the last record", 8, []int64{5}},
			{"the log end, which is empty", 9, nil},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				data := read(ctx, t, s, ref, c.offset)
				if got := offsets(data); !slices.Equal(got, c.want) {
					t.Errorf("Read from %d returned batches at %v, want %v", c.offset, got, c.want)
				}
				if data.LogStartOffset != 0 || data.LogEndOffset != 9 {
					t.Errorf("Read from %d returned watermarks %+v, want log 0 to 9", c.offset, data.Watermarks)
				}
			})
		}
	})

	t.Run("ReadOutsideTheLog", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		mustAppend(ctx, t, s, ref, batch(t, 3, 1))
		mustAppend(ctx, t, s, ref, batch(t, 2, 2))
		mustAppend(ctx, t, s, ref, batch(t, 4, 3))
		_, err := s.Truncate(ctx, ref, 3)
		wantNoError(t, err)

		for _, offset := range []int64{-1, 2, 10} {
			_, err := s.Read(ctx, ref, offset, domain.ReadLimit{MaxBytes: 1 << 20})
			wantCode(t, err, errors.OffsetOutOfRange)
		}
	})

	t.Run("ReadLimit", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		b1, b2, b3 := batch(t, 3, 1), batch(t, 2, 2), batch(t, 4, 3)
		mustAppend(ctx, t, s, ref, b1)
		mustAppend(ctx, t, s, ref, b2)
		mustAppend(ctx, t, s, ref, b3)
		two := int(sizes(b1, b2))

		cases := []struct {
			name   string
			offset int64
			limit  domain.ReadLimit
			want   []int64
		}{
			{"generous", 0, domain.ReadLimit{MaxBytes: 1 << 20}, []int64{0, 3, 5}},
			{"exactly two batches", 0, domain.ReadLimit{MaxBytes: two}, []int64{0, 3}},
			{"a byte short of two batches", 0, domain.ReadLimit{MaxBytes: two - 1}, []int64{0}},
			{"a byte past two batches, which is not enough for a third", 0, domain.ReadLimit{MaxBytes: two + 1}, []int64{0, 3}},
			{"short of the first batch", 0, domain.ReadLimit{MaxBytes: b1.Size() - 1}, nil},
			{"nothing", 0, domain.ReadLimit{}, nil},
			{"one byte", 0, domain.ReadLimit{MaxBytes: 1}, nil},
			{"the first batch however large", 0, domain.ReadLimit{MaxBytes: 1, MinOneBatch: true}, []int64{0}},
			{"the first batch with no budget", 0, domain.ReadLimit{MinOneBatch: true}, []int64{0}},
			{"the first batch of a later start", 3, domain.ReadLimit{MaxBytes: 1, MinOneBatch: true}, []int64{3}},
			{"no second batch when the first uses the budget", 0, domain.ReadLimit{MaxBytes: b1.Size() + 1, MinOneBatch: true}, []int64{0}},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				data, err := s.Read(ctx, ref, c.offset, c.limit)
				wantNoError(t, err)
				if got := offsets(data); !slices.Equal(got, c.want) {
					t.Errorf("Read from %d returned %v, want %v", c.offset, got, c.want)
				}
			})
		}
	})

	// A log with a hole in it, for the extents: [0-2], [4] and [5-8], with
	// nothing at 3.
	extentsLog := func(t *testing.T, s store.Store) (domain.PartitionRef, []*record.Batch) {
		t.Helper()
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		b1, b2, b3 := batch(t, 3, 1), batch(t, 2, 2), batch(t, 4, 3)
		for _, b := range []*record.Batch{b1, b2, b3} {
			mustAppend(ctx, t, s, ref, b)
		}
		kept := oneRecordAt(t, 4, 9)
		wantNoError(t, s.Replace(ctx, ref, 3, 5, []*record.Batch{kept}))
		// Append moved a copy of the third batch to where it went.
		return ref, []*record.Batch{b1, kept, b3.Rebased(5)}
	}

	t.Run("Extents", func(t *testing.T) {
		s := open(t)
		ref, batches := extentsLog(t, s)
		whole := extents(batches...)
		cases := []struct {
			name   string
			offset int64
			limit  int
			want   []domain.BatchExtent
		}{
			{"everything", 0, 3, whole},
			{"a limit past the end", 0, 100, whole},
			{"inside the first batch, which is first", 2, 3, whole},
			{"a hole, where the batch after it is first", 3, 3, whole[1:]},
			{"the start of a batch", 5, 3, whole[2:]},
			{"inside the last batch", 8, 3, whole[2:]},
			{"the log end, where there is nothing", 9, 3, nil},
			{"room for one", 0, 1, whole[:1]},
			{"room for two", 0, 2, whole[:2]},
			{"no room", 0, 0, nil},
			{"a limit that is not positive", 0, -1, nil},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				got, err := s.Extents(ctx, ref, c.offset, c.limit)
				wantNoError(t, err)
				if !slices.Equal(got, c.want) {
					t.Errorf("Extents from %d, at most %d, returned %+v; want %+v", c.offset, c.limit, got, c.want)
				}
			})
		}
		for _, offset := range []int64{-1, 10} {
			_, err := s.Extents(ctx, ref, offset, 3)
			wantCode(t, err, errors.OffsetOutOfRange)
		}
	})

	t.Run("ExtentsBefore", func(t *testing.T) {
		s := open(t)
		ref, batches := extentsLog(t, s)
		// The newest first: the log read back.
		newest := extents(batches[2], batches[1], batches[0])
		cases := []struct {
			name   string
			offset int64
			limit  int
			want   []domain.BatchExtent
		}{
			{"before the log end", 9, 3, newest},
			{"room for one, before the log end", 9, 1, newest[:1]},
			{"room for one, before a batch of one record", 5, 1, newest[1:2]},
			{"before the start of a batch, which is not before it", 5, 3, newest[1:]},
			{"inside a batch, which does not end before the offset", 8, 3, newest[1:]},
			{"before a hole", 3, 3, newest[2:]},
			{"before the log start, where there is nothing", 0, 3, nil},
			{"no room", 9, 0, nil},
			{"a limit that is not positive", 9, -1, nil},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				got, err := s.ExtentsBefore(ctx, ref, c.offset, c.limit)
				wantNoError(t, err)
				if !slices.Equal(got, c.want) {
					t.Errorf("ExtentsBefore %d, at most %d, returned %+v; want %+v", c.offset, c.limit, got, c.want)
				}
			})
		}
		for _, offset := range []int64{-1, 10} {
			_, err := s.ExtentsBefore(ctx, ref, offset, 3)
			wantCode(t, err, errors.OffsetOutOfRange)
		}
	})

	t.Run("UnknownPartition", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		b := batch(t, 1, 1)
		missing := domain.PartitionRef{Stream: "missing", Partition: 0}
		calls := []struct {
			name string
			call func(ref domain.PartitionRef) error
		}{
			{"Append", func(ref domain.PartitionRef) error {
				_, err := s.Append(ctx, ref, []*record.Batch{b})
				return err
			}},
			{"Read", func(ref domain.PartitionRef) error {
				_, err := s.Read(ctx, ref, 0, domain.ReadLimit{MaxBytes: 1})
				return err
			}},
			{"Extents", func(ref domain.PartitionRef) error {
				_, err := s.Extents(ctx, ref, 0, 1)
				return err
			}},
			{"ExtentsBefore", func(ref domain.PartitionRef) error {
				_, err := s.ExtentsBefore(ctx, ref, 0, 1)
				return err
			}},
			{"Watermarks", func(ref domain.PartitionRef) error { _, err := s.Watermarks(ctx, ref); return err }},
			{"OffsetForTimestamp", func(ref domain.PartitionRef) error {
				_, _, _, err := s.OffsetForTimestamp(ctx, ref, 0)
				return err
			}},
			{"MaxTimestamp", func(ref domain.PartitionRef) error {
				_, _, _, err := s.MaxTimestamp(ctx, ref)
				return err
			}},
			{"Truncate", func(ref domain.PartitionRef) error { _, err := s.Truncate(ctx, ref, 0); return err }},
			{"Replace", func(ref domain.PartitionRef) error { return s.Replace(ctx, ref, 0, 0, nil) }},
		}
		for _, c := range calls {
			t.Run(c.name+" on a missing stream", func(t *testing.T) { wantCode(t, c.call(missing), errors.UnknownStream) })
			for _, partition := range []int32{3, -1} {
				ref := domain.PartitionRef{Stream: "orders", Partition: partition}
				t.Run(c.name+" on partition "+strconv.Itoa(int(partition)), func(t *testing.T) {
					wantCode(t, c.call(ref), errors.UnknownPartition)
				})
			}
		}
		if data := read(ctx, t, s, domain.PartitionRef{Stream: "orders", Partition: 0}, 0); len(data.Batches) != 0 {
			t.Error("a failed append left batches behind")
		}
	})

	t.Run("Truncate", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		b1, b2, b3 := batch(t, 3, 1), batch(t, 2, 2), batch(t, 4, 3)
		mustAppend(ctx, t, s, ref, b1)
		mustAppend(ctx, t, s, ref, b2)
		mustAppend(ctx, t, s, ref, b3)

		// Every batch that ends below the new log start goes. A batch the
		// new log start falls inside is kept from there, as a batch of its
		// own: no batch of the log holds a record below its start. The rest
		// stay where they are.
		watermarks, err := s.Truncate(ctx, ref, 4)
		wantNoError(t, err)
		kept := batchAt(t, 1001, 1, 2)
		if want := (domain.Watermarks{LogStartOffset: 4, LogEndOffset: 9, SizeBytes: sizes(kept, b3)}); watermarks != want {
			t.Errorf("after Truncate(4): %+v, want %+v", watermarks, want)
		}
		data := read(ctx, t, s, ref, 4)
		if got := offsets(data); !slices.Equal(got, []int64{4, 5}) {
			t.Errorf("after Truncate(4) the batches are at %v, want 4 and 5", got)
		}
		if got := firstValue(t, data.Batches[0]); !bytes.Equal(got, bytes.Repeat([]byte{2}, 10)) {
			t.Errorf("the log starts with a record holding %v, want the second batch's last record", got)
		}

		// A new log start at or below the current one changes nothing.
		watermarks, err = s.Truncate(ctx, ref, 0)
		wantNoError(t, err)
		if watermarks.LogStartOffset != 4 || watermarks.SizeBytes != sizes(kept, b3) {
			t.Errorf("Truncate(0) changed the log to %+v", watermarks)
		}

		// Truncating to the log end empties the log.
		watermarks, err = s.Truncate(ctx, ref, 9)
		wantNoError(t, err)
		if want := (domain.Watermarks{LogStartOffset: 9, LogEndOffset: 9}); watermarks != want {
			t.Errorf("after Truncate(9): %+v, want %+v", watermarks, want)
		}
		if data := read(ctx, t, s, ref, 9); len(data.Batches) != 0 {
			t.Error("the log is not empty after truncating to its end")
		}

		for _, bad := range []int64{10, -1} {
			_, err = s.Truncate(ctx, ref, bad)
			wantCode(t, err, errors.OffsetOutOfRange)
		}

		// Appending continues from where the log left off.
		checkAppend(t, mustAppend(ctx, t, s, ref, b1), appendResult{base: 9, logEnd: 12})
	})

	t.Run("Replace", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		b1, b2, b3, b4 := batch(t, 3, 1), batch(t, 2, 2), batch(t, 4, 3), batch(t, 2, 4)
		for _, b := range []*record.Batch{b1, b2, b3, b4} {
			mustAppend(ctx, t, s, ref, b)
		}

		// Of the first two batches, at offsets 0 to 4, one record at
		// offset 1 and one at offset 4 survive.
		kept := []*record.Batch{oneRecordAt(t, 1, 9), oneRecordAt(t, 4, 8)}
		wantNoError(t, s.Replace(ctx, ref, 0, 5, kept))
		data := read(ctx, t, s, ref, 1)
		if got, want := offsets(data), []int64{1, 4, 5, 9}; !slices.Equal(got, want) {
			t.Fatalf("after Replace the batches are at %v, want %v", got, want)
		}
		if got := firstValue(t, data.Batches[0]); !slices.Equal(got, []byte{9}) {
			t.Errorf("the first replacement batch holds %v, want the record given", got)
		}
		want := domain.Watermarks{LogStartOffset: 1, LogEndOffset: 11, SizeBytes: sizes(kept[0], kept[1], b3, b4)}
		if data.Watermarks != want {
			t.Errorf("after Replace watermarks are %+v, want %+v", data.Watermarks, want)
		}

		// An empty replacement drops the range.
		wantNoError(t, s.Replace(ctx, ref, 5, 9, nil))
		if got := offsets(read(ctx, t, s, ref, 1)); !slices.Equal(got, []int64{1, 4, 9}) {
			t.Errorf("after an empty Replace the batches are at %v, want 1, 4 and 9", got)
		}

		// When the range starts at the log start, an empty replacement
		// moves the log start to the end of the range.
		wantNoError(t, s.Replace(ctx, ref, 1, 5, nil))
		data = read(ctx, t, s, ref, 5)
		if got := offsets(data); !slices.Equal(got, []int64{9}) || data.LogStartOffset != 5 || data.LogEndOffset != 11 {
			t.Errorf("after replacing the head the batches are at %v with watermarks %+v, want one batch at 9 and a log from 5 to 11", got, data.Watermarks)
		}

		// Both ends of the range must be inside the log.
		for _, r := range [][2]int64{{0, 5}, {9, 12}, {10, 9}, {9, 9}} {
			wantCode(t, s.Replace(ctx, ref, r[0], r[1], nil), errors.InvalidArgument)
		}
	})

	t.Run("ReplaceKeepsWhatWasParsed", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		mustAppend(ctx, t, s, ref, batch(t, 2, 1))
		built := oneRecordAt(t, 0, 7)
		buffer := bytes.Clone(built.Bytes())
		parsed, err := record.Parse(buffer)
		wantNoError(t, err)

		wantNoError(t, s.Replace(ctx, ref, 0, 2, []*record.Batch{parsed}))
		for i := range buffer {
			buffer[i] = 0xff
		}
		data := read(ctx, t, s, ref, 0)
		if len(data.Batches) != 1 || !bytes.Equal(data.Batches[0].Bytes(), built.Bytes()) {
			t.Error("the replaced batch changed with the buffer it was parsed from")
		}
	})

	t.Run("ReplaceRejectsABadLayout", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		mustAppend(ctx, t, s, ref, batch(t, 3, 1))
		mustAppend(ctx, t, s, ref, batch(t, 2, 2))
		mustAppend(ctx, t, s, ref, batch(t, 4, 3))
		before := read(ctx, t, s, ref, 0)

		invalid := []struct {
			name    string
			from    int64
			to      int64
			batches []*record.Batch
		}{
			{"a batch straddles the start of the range", 2, 9, nil},
			{"a batch straddles the end of the range", 5, 8, nil},
			{"a replacement starts before the range", 5, 9, []*record.Batch{oneRecordAt(t, 4, 9)}},
			{"a replacement reaches past the range", 5, 9, []*record.Batch{oneRecordAt(t, 9, 9)}},
			{"replacements overlap", 5, 9, []*record.Batch{oneRecordAt(t, 6, 9), oneRecordAt(t, 6, 8)}},
			{"replacements are out of order", 5, 9, []*record.Batch{oneRecordAt(t, 7, 9), oneRecordAt(t, 6, 8)}},
		}
		for _, c := range invalid {
			t.Run(c.name, func(t *testing.T) { wantCode(t, s.Replace(ctx, ref, c.from, c.to, c.batches), errors.InvalidArgument) })
		}

		after := read(ctx, t, s, ref, 0)
		if !slices.Equal(offsets(before), offsets(after)) || before.Watermarks != after.Watermarks {
			t.Error("a rejected Replace changed the log")
		}
	})

	t.Run("TimestampLookups", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		mustAppend(ctx, t, s, ref, batchAt(t, 1000, 3, 1))
		mustAppend(ctx, t, s, ref, batchAt(t, 2000, 2, 2))
		mustAppend(ctx, t, s, ref, batchAt(t, 3000, 3, 3))

		for _, c := range []struct {
			at     int64
			offset int64
			found  bool
		}{
			{at: 0, offset: 0, found: true},
			{at: 1000, offset: 0, found: true},
			{at: 1001, offset: 1, found: true},
			{at: 1002, offset: 2, found: true},
			{at: 1003, offset: 3, found: true}, // the first record of the next batch in time
			{at: 2500, offset: 5, found: true},
			{at: 3002, offset: 7, found: true},
			{at: 3003, found: false},
		} {
			offset, _, found, err := s.OffsetForTimestamp(ctx, ref, c.at)
			wantNoError(t, err)
			if offset != c.offset || found != c.found {
				t.Errorf("OffsetForTimestamp(%d) = %d, %t; want %d, %t", c.at, offset, found, c.offset, c.found)
			}
		}

		offset, timestamp, found, err := s.MaxTimestamp(ctx, ref)
		wantNoError(t, err)
		if offset != 7 || timestamp != 3002 || !found {
			t.Errorf("MaxTimestamp = %d, %d, %t; want 7, 3002, true", offset, timestamp, found)
		}

		// A truncated log no longer has the early timestamps.
		_, err = s.Truncate(ctx, ref, 5)
		wantNoError(t, err)
		offset, _, found, err = s.OffsetForTimestamp(ctx, ref, 1003)
		wantNoError(t, err)
		if offset != 5 || !found {
			t.Errorf("OffsetForTimestamp(1003) after the truncate = %d, %t; want 5, true", offset, found)
		}
	})

	t.Run("TimestampLookupsOnAnEmptyLog", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}

		_, _, found, err := s.OffsetForTimestamp(ctx, ref, 0)
		wantNoError(t, err)
		if found {
			t.Error("OffsetForTimestamp found a record in an empty log")
		}
		_, _, found, err = s.MaxTimestamp(ctx, ref)
		wantNoError(t, err)
		if found {
			t.Error("MaxTimestamp found a record in an empty log")
		}
	})
}
