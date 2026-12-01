package kafka_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// partitionAt is a fetch request's entry for a partition to read from the
// offset.
func partitionAt(partition int32, offset int64) kmsg.FetchRequestTopicPartition {
	return kmsg.FetchRequestTopicPartition{Partition: partition, FetchOffset: offset}
}

// A partition that cannot be read says why, and gives what watermarks it
// has: one that is not there has none, which -1 says.
func TestFetchRefusesPartitions(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)
	produce(ctx, t, c, 12, "orders", 0, oneRecord("k", "v"))

	resp := ask[*kmsg.FetchResponse](ctx, t, c, &kmsg.FetchRequest{
		Version:   12,
		ReplicaID: -1,
		Topics: []kmsg.FetchRequestTopic{
			{Topic: "missing", Partitions: []kmsg.FetchRequestTopicPartition{partitionAt(0, 0)}},
			{Topic: "orders", Partitions: []kmsg.FetchRequestTopicPartition{
				partitionAt(3, 0),
				partitionAt(0, 7),
				partitionAt(0, 0),
			}},
		},
	})
	missing, orders := resp.Topics[0].Partitions[0], resp.Topics[1].Partitions
	if missing.ErrorCode != 3 || missing.HighWatermark != -1 || missing.LogStartOffset != -1 || missing.LastStableOffset != -1 {
		t.Errorf("a missing topic: %+v", missing)
	}
	if orders[0].ErrorCode != 3 || orders[0].HighWatermark != -1 {
		t.Errorf("a missing partition: %+v", orders[0])
	}
	// An offset outside the log is refused with the log's bounds, which is
	// how a reader sees where it may read.
	if orders[1].ErrorCode != 1 || orders[1].HighWatermark != 1 || orders[1].LogStartOffset != 0 || len(orders[1].RecordBatches) != 0 {
		t.Errorf("an offset past the end: %+v", orders[1])
	}
	if got := valuesIn(t, orders[2].RecordBatches); orders[2].ErrorCode != 0 || !slices.Equal(got, []string{"v"}) {
		t.Errorf("a good partition: error %d, %q", orders[2].ErrorCode, got)
	}
}

// A reader always makes progress: the first batch comes back however little
// room the read has, and what is after it only as it fits.
func TestFetchBounds(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 2)
	a, b2 := oneRecord("k", "a"), oneRecord("k", "b")
	produce(ctx, t, c, 12, "orders", 0, a, b2)
	produce(ctx, t, c, 12, "orders", 1, a)

	// Less room than a batch, in the partition and in the request alike.
	for _, opts := range []fetchOptions{{partitionBytes: 1}, {requestBytes: 1}} {
		if got := valuesIn(t, fetch(ctx, t, c, 12, "orders", 0, 0, opts).RecordBatches); !slices.Equal(got, []string{"a"}) {
			t.Errorf("fetch with %+v: %q, want the first batch alone", opts, got)
		}
	}
	if got := valuesIn(t, fetch(ctx, t, c, 12, "orders", 0, 0, fetchOptions{}).RecordBatches); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("fetch with room: %q", got)
	}

	// Two partitions, and room in the request for one batch: the first
	// comes back whole, and the second only says where it is.
	resp := ask[*kmsg.FetchResponse](ctx, t, c, &kmsg.FetchRequest{
		Version:   12,
		ReplicaID: -1,
		MaxBytes:  int32(len(a) + 1),
		Topics:    []kmsg.FetchRequestTopic{{Topic: "orders", Partitions: []kmsg.FetchRequestTopicPartition{partitionAt(0, 0), partitionAt(1, 0)}}},
	})
	first, second := resp.Topics[0].Partitions[0], resp.Topics[0].Partitions[1]
	if got := valuesIn(t, first.RecordBatches); first.ErrorCode != 0 || !slices.Equal(got, []string{"a"}) {
		t.Errorf("the first partition: error %d, %q", first.ErrorCode, got)
	}
	if got := valuesIn(t, second.RecordBatches); second.ErrorCode != 0 || len(got) != 0 || second.HighWatermark != 1 {
		t.Errorf("the second partition: error %d, %q, high watermark %d", second.ErrorCode, got, second.HighWatermark)
	}
}

// What a partition with nothing to give carries is an empty payload, not a
// null one: Kafka writes the size 0, and a client that counts the bytes it
// is handed (kafka-go's reader, sarama's consumer) takes -1 for a broken
// answer. Every version carries it, on whichever side of the batches, and
// so does a partition that answers with an error.
func TestFetchEmptyCarriesEmptyRecords(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)
	produce(ctx, t, c, 12, "orders", 0, oneRecord("k", "v"))

	for _, version := range []int16{0, 3, 4, 12} {
		atEnd := fetch(ctx, t, c, version, "orders", 0, 1, fetchOptions{maxWait: 10 * time.Millisecond})
		if atEnd.ErrorCode != 0 || atEnd.RecordBatches == nil {
			t.Errorf("fetch version %d at the end of the log: error %d, records %v", version, atEnd.ErrorCode, atEnd.RecordBatches)
		}
	}
	missing := fetch(ctx, t, c, 4, "orders", 3, 0, fetchOptions{maxWait: 10 * time.Millisecond})
	if missing.ErrorCode == 0 || missing.RecordBatches == nil {
		t.Errorf("a missing partition: error %d, records %v", missing.ErrorCode, missing.RecordBatches)
	}
}

// What a consumer of the old formats reads carries the timestamps the
// producer stamped: the messages of the second format each carry theirs,
// and the first format carries none.
func TestFetchLegacyTimestamps(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)
	produce(ctx, t, c, 9, "orders", 0, records("k", 1000, "v1", "v2"))

	stampsOf := func(version int16) []int64 {
		t.Helper()
		batches, err := record.ParseMessageSets(fetch(ctx, t, c, version, "orders", 0, 0, fetchOptions{}).RecordBatches)
		if err != nil {
			t.Fatalf("fetch version %d: parse: %v", version, err)
		}
		var stamps []int64
		for _, batch := range batches {
			list, err := batch.Records()
			if err != nil {
				t.Fatalf("fetch version %d: records: %v", version, err)
			}
			stamps = append(stamps, list[0].Timestamp)
		}
		return stamps
	}
	if got := stampsOf(1); !slices.Equal(got, []int64{1000, 1001}) {
		t.Errorf("the messages of the second format are stamped %v, want 1000 and 1001", got)
	}
	if got := stampsOf(0); !slices.Equal(got, []int64{-1, -1}) {
		t.Errorf("the messages of the first format are stamped %v, where they carry none", got)
	}
}

// A reader asking for more than is there yet waits for it, up to how long
// it asks to; and it stops waiting once it has as much as it asked for.
func TestFetchWaits(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)

	started := time.Now()
	got := fetch(ctx, t, c, 12, "orders", 0, 0, fetchOptions{maxWait: 300 * time.Millisecond})
	if waited := time.Since(started); len(got.RecordBatches) != 0 || waited < 250*time.Millisecond || waited > 2*time.Second {
		t.Errorf("an empty read waited %s and returned %q", waited, got.RecordBatches)
	}

	// Records that arrive while the read waits end the wait.
	go func() {
		time.Sleep(100 * time.Millisecond)
		b.engine.Produce(ctx, engine.ProduceRequest{Streams: []engine.ProduceStream{{Name: "orders", Partitions: []engine.ProducePartition{{Partition: 0, Batches: []*record.Batch{batchOf("k", 2000, "v")}}}}}})
	}()
	started = time.Now()
	got = fetch(ctx, t, c, 12, "orders", 0, 0, fetchOptions{maxWait: 5 * time.Second})
	if waited, have := time.Since(started), valuesIn(t, got.RecordBatches); !slices.Equal(have, []string{"v"}) || waited > time.Second {
		t.Errorf("the read waited %s and returned %q", waited, have)
	}

	// As much as was asked for never came: the read returns with what
	// there is when its time is up.
	produce(ctx, t, c, 12, "orders", 0, oneRecord("k", "late"))
	started = time.Now()
	got = fetch(ctx, t, c, 12, "orders", 0, 1, fetchOptions{maxWait: 300 * time.Millisecond, minBytes: 1 << 20})
	if waited, have := time.Since(started), valuesIn(t, got.RecordBatches); !slices.Equal(have, []string{"late"}) || waited < 250*time.Millisecond {
		t.Errorf("the read waited %s and returned %q", waited, have)
	}
}
