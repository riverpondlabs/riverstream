package engine

import (
	"context"
	stderrors "errors"
	"testing"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

func TestListOffsets(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 2, nil)
	produce(ctx, t, e, "orders", 0, stamped(1000, "a", "1"), stamped(2000, "b", "2"), stamped(2001, "c", "3"))

	cases := []struct {
		name      string
		timestamp int64
		offset    int64
		at        int64
	}{
		{"the earliest", EarliestOffset, 0, -1},
		{"the latest", LatestOffset, 3, -1},
		{"the latest timestamp", LatestTimestamp, 2, 2001},
		{"before the first record", 0, 0, 1000},
		{"at a record's timestamp", 2000, 1, 2000},
		{"between records", 1001, 1, 2000},
		{"after the last record", 2002, -1, -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			result := e.ListOffsets(ctx, "orders", []ListOffset{{Partition: 0, Timestamp: c.timestamp}})[0]
			if result.Err != nil || result.Offset != c.offset || result.Timestamp != c.at {
				t.Errorf("ListOffsets(%d) = %+v; want offset %d at %d", c.timestamp, result, c.offset, c.at)
			}
		})
	}
	t.Run("an empty partition", func(t *testing.T) {
		for _, o := range []ListOffset{{Partition: 1, Timestamp: EarliestOffset}, {Partition: 1, Timestamp: LatestOffset}} {
			if result := e.ListOffsets(ctx, "orders", []ListOffset{o})[0]; result.Err != nil || result.Offset != 0 {
				t.Errorf("ListOffsets(%d) on an empty partition = %+v, want offset 0", o.Timestamp, result)
			}
		}
		if result := e.ListOffsets(ctx, "orders", []ListOffset{{Partition: 1, Timestamp: LatestTimestamp}})[0]; result.Err != nil || result.Offset != -1 {
			t.Errorf("the latest timestamp of an empty partition = %+v, want offset -1", result)
		}
	})

	// Positions this engine does not have, and partitions that do not
	// exist, are errors for their place.
	for _, timestamp := range []int64{-3, -5, -100} {
		if result := e.ListOffsets(ctx, "orders", []ListOffset{{Timestamp: timestamp}})[0]; !stderrors.Is(result.Err, errors.InvalidArgument) {
			t.Errorf("ListOffsets(%d): err = %v, want InvalidArgument", timestamp, result.Err)
		}
	}
	if result := e.ListOffsets(ctx, "orders", []ListOffset{{Partition: 7, Timestamp: LatestOffset}})[0]; !stderrors.Is(result.Err, errors.UnknownPartition) {
		t.Errorf("a missing partition: err = %v, want UnknownPartition", result.Err)
	}
	if result := e.ListOffsets(ctx, "missing", []ListOffset{{Timestamp: LatestOffset}})[0]; !stderrors.Is(result.Err, errors.UnknownStream) {
		t.Errorf("a missing stream: err = %v, want UnknownStream", result.Err)
	}
}

func TestDeleteRecords(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, nil)
	produce(ctx, t, e, "orders", 0,
		mustBuild(record.NewBuilder().Add(0, 0, nil, []byte("1"), nil).Add(1, 0, nil, []byte("2"), nil).Add(2, 0, nil, []byte("3"), nil), 0, 1000), // 0 to 2
		mustBuild(record.NewBuilder().Add(0, 0, nil, []byte("4"), nil).Add(1, 0, nil, []byte("5"), nil), 0, 1000),                                  // 3 and 4
		mustBuild(record.NewBuilder().Add(0, 0, nil, []byte("6"), nil).Add(1, 0, nil, []byte("7"), nil), 0, 1000),                                  // 5 and 6
	)

	// Every record below the offset goes, through the middle of a batch
	// or not, and the new lowest offset comes back. The offset falls
	// inside the batch of records 3 and 4, which is kept from the record
	// 4 on: a read from the log start gets that record and none below.
	result := e.DeleteRecords(ctx, "orders", []DeleteRecordsPartition{{Partition: 0, Offset: 4}})[0]
	if result.Err != nil || result.LowWatermark != 4 {
		t.Fatalf("DeleteRecords(4) = %+v", result)
	}
	if start, end := watermarks(ctx, t, e, "orders", 0); start != 4 || end != 7 {
		t.Errorf("after DeleteRecords(4) the log runs from %d to %d, want 4 to 7", start, end)
	}
	if records, _ := read(ctx, t, e, "orders", 0, 4); !equalStrings(values(records), []string{"5", "6", "7"}) {
		t.Errorf("the partition holds %v from its start, want records 4 to 6 alone", values(records))
	}

	// An offset at or below the lowest one removes nothing, and is not an
	// error: it says where the log starts.
	result = e.DeleteRecords(ctx, "orders", []DeleteRecordsPartition{{Partition: 0, Offset: 0}})[0]
	if result.Err != nil || result.LowWatermark != 4 {
		t.Errorf("DeleteRecords(0) = %+v, want no error and the lowest offset 4", result)
	}

	// An offset beyond the log, or below -1, is an error and removes
	// nothing.
	for _, offset := range []int64{8, -5} {
		if result := e.DeleteRecords(ctx, "orders", []DeleteRecordsPartition{{Partition: 0, Offset: offset}})[0]; !stderrors.Is(result.Err, errors.OffsetOutOfRange) || result.LowWatermark != -1 {
			t.Errorf("DeleteRecords(%d) = %+v, want OffsetOutOfRange", offset, result)
		}
	}
	if start, _ := watermarks(ctx, t, e, "orders", 0); start != 4 {
		t.Errorf("a refused request removed records: the log starts at %d", start)
	}
	if result := e.DeleteRecords(ctx, "orders", []DeleteRecordsPartition{{Partition: 7, Offset: 0}})[0]; !stderrors.Is(result.Err, errors.UnknownPartition) {
		t.Errorf("a missing partition: err = %v, want UnknownPartition", result.Err)
	}

	// -1 removes every record.
	result = e.DeleteRecords(ctx, "orders", []DeleteRecordsPartition{{Partition: 0, Offset: -1}})[0]
	if result.Err != nil || result.LowWatermark != 7 {
		t.Errorf("DeleteRecords(-1) = %+v, want the partition emptied", result)
	}
	if start, end := watermarks(ctx, t, e, "orders", 0); start != 7 || end != 7 {
		t.Errorf("after DeleteRecords(-1) the log runs from %d to %d, want 7 to 7", start, end)
	}
}

// An explicit removal stops where a read still has records to give, as
// retention does, and says where the log starts afterwards.
func TestDeleteRecordsKeepsWhatAReadHasToGive(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, nil)
	produce(ctx, t, e, "orders", 0, one("a", "1"), one("b", "2"), one("c", "3"))

	// The read has records from 1 on to give, and keeps them where they
	// are.
	got := e.Fetch(ctx, readOrders(1))
	result := e.DeleteRecords(ctx, "orders", []DeleteRecordsPartition{{Partition: 0, Offset: 3}})[0]
	if result.Err != nil || result.LowWatermark != 1 {
		t.Fatalf("DeleteRecords(3) under a read = %+v, want low watermark 1", result)
	}
	if start, end := watermarks(ctx, t, e, "orders", 0); start != 1 || end != 3 {
		t.Errorf("under the read the log runs from %d to %d, want 1 to 3", start, end)
	}
	b, err := got.Streams[0].Partitions[0].Batches().Next(ctx)
	if err != nil || b.BaseOffset() != 1 {
		t.Fatalf("the read gives the batch at %v, err %v; want the batch at 1", b, err)
	}
	got.Close()

	// With the read closed, the removal finishes.
	result = e.DeleteRecords(ctx, "orders", []DeleteRecordsPartition{{Partition: 0, Offset: 3}})[0]
	if result.Err != nil || result.LowWatermark != 3 {
		t.Errorf("DeleteRecords(3) after the read = %+v, want low watermark 3", result)
	}
	if start, end := watermarks(ctx, t, e, "orders", 0); start != 3 || end != 3 {
		t.Errorf("after the read the log runs from %d to %d, want 3 to 3", start, end)
	}
}

func TestInitProducerID(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	var last int64 = -1
	for range 3 {
		id, epoch, err := e.InitProducerID(ctx)
		if err != nil || id <= last || epoch != 0 {
			t.Fatalf("InitProducerID = %d, %d, %v; want an id above %d and epoch 0", id, epoch, err, last)
		}
		last = id
	}
}
