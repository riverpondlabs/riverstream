package kafka_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// position asks where a partition's log is: the end with -1, the start
// with -2, and the first record at or after a time with it.
func position(ctx context.Context, t *testing.T, c *kafkaclient.Client, version int16, topic string, partition int32, timestamp int64) kmsg.ListOffsetsResponseTopicPartition {
	t.Helper()
	resp := ask[*kmsg.ListOffsetsResponse](ctx, t, c, &kmsg.ListOffsetsRequest{
		Version:   version,
		ReplicaID: -1,
		Topics: []kmsg.ListOffsetsRequestTopic{{
			Topic:      topic,
			Partitions: []kmsg.ListOffsetsRequestTopicPartition{{Partition: partition, Timestamp: timestamp, MaxNumOffsets: 1}},
		}},
	})
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("ListOffsets: the answer has %d topics", len(resp.Topics))
	}
	return resp.Topics[0].Partitions[0]
}

func TestListOffsets(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)
	produce(ctx, t, c, 12, "orders", 0, records("k", 1000, "a", "b"), records("k", 3000, "c"))
	// The log holds records stamped 1000, 1001 and 3000.

	lookups := []struct {
		name          string
		timestamp     int64
		wantOffset    int64
		wantTimestamp int64
	}{
		{"the end", -1, 3, -1},
		{"the start", -2, 0, -1},
		{"a time before the log", 0, 0, 1000},
		{"a time inside the log", 1001, 1, 1001},
		{"a time between two batches", 2000, 2, 3000},
		{"a time past the log", 9999, -1, -1},
		{"the latest timestamp", -4, 2, 3000},
	}
	for _, l := range lookups {
		for _, version := range []int16{0, 1, 6} {
			got := position(ctx, t, c, version, "orders", 0, l.timestamp)
			if got.ErrorCode != 0 {
				t.Errorf("version %d, %s: error %d", version, l.name, got.ErrorCode)
			}
			// Version 0 has the offsets in a list, with none at all for
			// no position.
			if version == 0 {
				want := []int64(nil)
				if l.wantOffset >= 0 {
					want = []int64{l.wantOffset}
				}
				if !slices.Equal(got.OldStyleOffsets, want) {
					t.Errorf("version 0, %s: offsets %v, want %v", l.name, got.OldStyleOffsets, want)
				}
				continue
			}
			// After it, an offset of -1 and the record's time, or -1
			// when no time was asked.
			if got.Offset != l.wantOffset || got.Timestamp != l.wantTimestamp {
				t.Errorf("version %d, %s: offset %d at %d, want %d at %d", version, l.name, got.Offset, got.Timestamp, l.wantOffset, l.wantTimestamp)
			}
		}
	}

	if got := position(ctx, t, c, 1, "missing", 0, -1); got.ErrorCode != 3 || got.Offset != -1 {
		t.Errorf("a missing topic: %+v", got)
	}
	if got := position(ctx, t, c, 1, "orders", 3, -1); got.ErrorCode != 3 || got.Offset != -1 {
		t.Errorf("a missing partition: %+v", got)
	}
}

func TestDeleteRecords(t *testing.T) {
	for _, version := range []int16{0, 2} {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			b := startBroker(t, nil, nil)
			c := dial(t, b)
			ctx := context.Background()
			createTopic(ctx, t, c, "orders", 1)
			produce(ctx, t, c, 12, "orders", 0, records("k", 1000, "a", "b", "c"))

			deleteBelow := func(partition int32, offset int64) kmsg.DeleteRecordsResponseTopicPartition {
				t.Helper()
				resp := ask[*kmsg.DeleteRecordsResponse](ctx, t, c, &kmsg.DeleteRecordsRequest{
					Version: version,
					Topics:  []kmsg.DeleteRecordsRequestTopic{{Topic: "orders", Partitions: []kmsg.DeleteRecordsRequestTopicPartition{{Partition: partition, Offset: offset}}}},
				})
				return resp.Topics[0].Partitions[0]
			}

			if got := deleteBelow(0, 9); got.ErrorCode != 1 || got.LowWatermark != -1 {
				t.Errorf("an offset past the end: %+v", got)
			}
			if got := deleteBelow(3, 0); got.ErrorCode != 3 || got.LowWatermark != -1 {
				t.Errorf("a missing partition: %+v", got)
			}
			// An offset at or below the start removes nothing, and is no
			// error.
			if got := deleteBelow(0, 0); got.ErrorCode != 0 || got.LowWatermark != 0 {
				t.Errorf("the start itself: %+v", got)
			}

			if got := deleteBelow(0, 2); got.ErrorCode != 0 || got.LowWatermark != 2 {
				t.Errorf("below the third record: %+v", got)
			}
			if got := fetch(ctx, t, c, 12, "orders", 0, 0, fetchOptions{}); got.ErrorCode != 1 || got.LogStartOffset != 2 {
				t.Errorf("a read from what was removed: %+v", got)
			}
			if got := valuesIn(t, fetch(ctx, t, c, 12, "orders", 0, 2, fetchOptions{}).RecordBatches); !slices.Equal(got, []string{"c"}) {
				t.Errorf("the log holds %q, want the third record alone", got)
			}
			if got := position(ctx, t, c, 1, "orders", 0, -2); got.Offset != 2 {
				t.Errorf("the log starts at %d, want 2", got.Offset)
			}

			// An offset of -1 keeps no record.
			if got := deleteBelow(0, -1); got.ErrorCode != 0 || got.LowWatermark != 3 {
				t.Errorf("everything: %+v", got)
			}
			if got := position(ctx, t, c, 1, "orders", 0, -2); got.Offset != 3 {
				t.Errorf("the log starts at %d, want 3", got.Offset)
			}
		})
	}
}
