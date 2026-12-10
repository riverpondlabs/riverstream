package kafka_test

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// toPartition is a produce request's entry for a topic with one partition,
// to which the batches go, one after the other.
func toPartition(topic string, partition int32, batches ...[]byte) kmsg.ProduceRequestTopic {
	var data []byte
	for _, b := range batches {
		data = append(data, b...)
	}
	return kmsg.ProduceRequestTopic{Topic: topic, Partitions: []kmsg.ProduceRequestTopicPartition{{Partition: partition, Records: data}}}
}

// Records are produced at every version a client may ask in, and read back
// at every version of a fetch.
func TestProduceAndFetch(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	for _, pv := range []int16{3, 9, 12} {
		t.Run(fmt.Sprintf("produce version %d", pv), func(t *testing.T) {
			topic := fmt.Sprintf("orders-%d", pv)
			createTopic(ctx, t, c, topic, 2)

			first := produce(ctx, t, c, pv, topic, 0, records("k", 1000, "v1", "v2"))
			// Before version 5 the answer has no log start offset.
			wantStart := int64(-1)
			if pv >= 5 {
				wantStart = 0
			}
			if first.ErrorCode != 0 || first.BaseOffset != 0 || first.LogStartOffset != wantStart || first.LogAppendTime != -1 {
				t.Errorf("the first batch: %+v", first)
			}
			second := produce(ctx, t, c, pv, topic, 0, oneRecord("k", "v3"))
			other := produce(ctx, t, c, pv, topic, 1, oneRecord("k", "v4"))
			if second.BaseOffset != 2 || other.BaseOffset != 0 {
				t.Errorf("offsets %d and %d, want 2 and 0", second.BaseOffset, other.BaseOffset)
			}

			for _, fv := range []int16{4, 11, 12} {
				got := fetch(ctx, t, c, fv, topic, 0, 0, fetchOptions{})
				// Before version 4 there is no last stable offset, and
				// before version 5 no log start offset.
				wantStable, wantStart := int64(-1), int64(-1)
				if fv >= 4 {
					wantStable = 3
				}
				if fv >= 5 {
					wantStart = 0
				}
				if got.ErrorCode != 0 || got.HighWatermark != 3 || got.LastStableOffset != wantStable || got.LogStartOffset != wantStart {
					t.Errorf("fetch version %d: %+v", fv, got)
				}
				if got := valuesIn(t, got.RecordBatches); !slices.Equal(got, []string{"v1", "v2", "v3"}) {
					t.Errorf("fetch version %d from 0: %q", fv, got)
				}
				// A read from inside a batch starts with the batch, which
				// comes back whole: the reader drops what is below.
				if got := valuesIn(t, fetch(ctx, t, c, fv, topic, 0, 1, fetchOptions{}).RecordBatches); !slices.Equal(got, []string{"v1", "v2", "v3"}) {
					t.Errorf("fetch version %d from 1: %q", fv, got)
				}
				if got := valuesIn(t, fetch(ctx, t, c, fv, topic, 0, 3, fetchOptions{maxWait: 20 * time.Millisecond}).RecordBatches); len(got) != 0 {
					t.Errorf("fetch version %d from the end: %q", fv, got)
				}
				if got := valuesIn(t, fetch(ctx, t, c, fv, topic, 1, 0, fetchOptions{}).RecordBatches); !slices.Equal(got, []string{"v4"}) {
					t.Errorf("fetch version %d partition 1: %q", fv, got)
				}
			}
		})
	}
}

// The versions before batches carry message sets: a producer of them is
// answered as Kafka answers it, and what it sent is read back whole by a
// consumer of any version.
func TestProduceAndFetchLegacyFormats(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	for _, pv := range []int16{0, 1, 2} {
		t.Run(fmt.Sprintf("produce version %d", pv), func(t *testing.T) {
			topic := fmt.Sprintf("legacy-%d", pv)
			createTopic(ctx, t, c, topic, 1)

			// The message format a producer of the version sends: the
			// first version's messages carry no timestamp, and the two
			// after carry one.
			format := byte(0)
			if pv > 0 {
				format = 1
			}
			first := produce(ctx, t, c, pv, topic, 0, messageSetOf(format, "k", 1000, "v1", "v2"))
			if first.ErrorCode != 0 || first.BaseOffset != 0 {
				t.Errorf("the first set: %+v", first)
			}
			second := produce(ctx, t, c, pv, topic, 0, messageSetOf(format, "k", 2000, "v3"))
			if second.BaseOffset != 2 {
				t.Errorf("the second set sits at %d, want 2", second.BaseOffset)
			}

			// A consumer of any version reads them: the versions before
			// batches as message sets, and the ones after as batches.
			for _, fv := range []int16{0, 1, 2, 3, 12} {
				got := fetch(ctx, t, c, fv, topic, 0, 0, fetchOptions{})
				if got.ErrorCode != 0 || got.HighWatermark != 3 {
					t.Errorf("fetch version %d: %+v", fv, got)
				}
				var values []string
				if fv < 4 {
					values = messagesIn(t, got.RecordBatches)
				} else {
					values = valuesIn(t, got.RecordBatches)
				}
				if !slices.Equal(values, []string{"v1", "v2", "v3"}) {
					t.Errorf("fetch version %d reads %q", fv, values)
				}
			}
		})
	}
}

// A partition may carry more than one batch in a request. They all go in,
// in order, under the offset of the first.
func TestProduceManyBatches(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)

	got := produce(ctx, t, c, 9, "orders", 0, records("k", 1000, "v1", "v2"), oneRecord("k", "v3"))
	if got.ErrorCode != 0 || got.BaseOffset != 0 {
		t.Errorf("two batches: %+v", got)
	}
	fetched := fetch(ctx, t, c, 12, "orders", 0, 0, fetchOptions{})
	if batches := batchesIn(t, fetched.RecordBatches); len(batches) != 2 {
		t.Errorf("the log holds %d batches, want 2", len(batches))
	}
	if got := valuesIn(t, fetched.RecordBatches); !slices.Equal(got, []string{"v1", "v2", "v3"}) {
		t.Errorf("the log holds %q", got)
	}
}

// A partition is refused on its own, with what is wrong with it; the rest
// of the request is appended.
func TestProduceRefusesPartitions(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 2)

	corrupt := oneRecord("k", "v")
	corrupt[len(corrupt)-1] ^= 0xff
	truncated := oneRecord("k", "v")[:20]
	resp := ask[*kmsg.ProduceResponse](ctx, t, c, &kmsg.ProduceRequest{
		Version: 12,
		Acks:    -1,
		Topics: []kmsg.ProduceRequestTopic{
			toPartition("missing", 0, oneRecord("k", "v")),
			{Topic: "orders", Partitions: []kmsg.ProduceRequestTopicPartition{
				{Partition: 7, Records: oneRecord("k", "v")},
				{Partition: 0, Records: corrupt},
				{Partition: 2, Records: truncated},
				{Partition: 1, Records: oneRecord("k", "kept")},
			}},
		},
	})
	missing, orders := resp.Topics[0].Partitions[0], resp.Topics[1].Partitions
	if resp.Topics[0].Topic != "missing" || missing.ErrorCode != 3 || missing.BaseOffset != -1 {
		t.Errorf("a missing topic: %+v", missing)
	}
	var got []int16
	for _, p := range orders {
		got = append(got, p.ErrorCode)
	}
	if want := []int16{3, 2, 2, 0}; !slices.Equal(got, want) {
		t.Errorf("errors %v, want %v", got, want)
	}
	for _, p := range orders[:3] {
		if p.BaseOffset != -1 || p.LogStartOffset != -1 || p.ErrorMessage == nil || *p.ErrorMessage == "" {
			t.Errorf("a refused partition says %+v", p)
		}
	}
	if got := valuesIn(t, fetch(ctx, t, c, 12, "orders", 1, 0, fetchOptions{}).RecordBatches); !slices.Equal(got, []string{"kept"}) {
		t.Errorf("partition 1 holds %q, want the record that was fine", got)
	}
}

// A topic nobody made is made by the produce itself, in every format a
// producer sends, when the broker is set to make one there; otherwise the
// produce is refused as one to a missing topic, as Kafka's broker refuses it.
func TestProduceMakesATopicOnDemand(t *testing.T) {
	for _, pv := range []int16{0, 2, 3, 12} {
		t.Run(fmt.Sprintf("produce version %d", pv), func(t *testing.T) {
			b := startBroker(t, nil, func(cfg *engine.Config) {
				cfg.AutoCreateStreamsOnProduce = true
				cfg.DefaultPartitions = 2
			})
			c := dial(t, b)
			ctx := context.Background()

			// What a producer of the version sends: a message set before
			// version 3, a batch from it on.
			sent := records("k", 1000, "v1")
			if pv < 3 {
				format := byte(0)
				if pv > 0 {
					format = 1
				}
				sent = messageSetOf(format, "k", 1000, "v1")
			}
			got := produce(ctx, t, c, pv, "fresh", 1, sent)
			if got.ErrorCode != 0 || got.BaseOffset != 0 {
				t.Errorf("the batch: %+v", got)
			}
			// The topic was made with the default partitions, and what was
			// sent is there to read.
			meta := metadataOf(ctx, t, c, 12, "fresh")
			if m := meta.Topics[0]; m.ErrorCode != 0 || len(m.Partitions) != 2 {
				t.Errorf("the topic was not made with the default partitions: %+v", m)
			}
			if got := valuesIn(t, fetch(ctx, t, c, 12, "fresh", 1, 0, fetchOptions{}).RecordBatches); !slices.Equal(got, []string{"v1"}) {
				t.Errorf("partition 1 holds %q", got)
			}
		})
	}

	t.Run("off", func(t *testing.T) {
		b := startBroker(t, nil, nil)
		c := dial(t, b)
		got := produce(context.Background(), t, c, 9, "fresh", 0, oneRecord("k", "v"))
		if got.ErrorCode != 3 {
			t.Errorf("a missing topic: error %d, want 3", got.ErrorCode)
		}
	})
}

// What a producer asks for and cannot have is refused as a whole, and
// nothing of it is appended.
func TestProduceRefused(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		req  *kmsg.ProduceRequest
		want int16
	}{
		{
			"a transactional id",
			&kmsg.ProduceRequest{Version: 9, Acks: -1, TransactionID: ptr("tx"), Topics: []kmsg.ProduceRequestTopic{toPartition("orders", 0, oneRecord("k", "v"))}},
			53,
		},
		{
			"acks of 2",
			&kmsg.ProduceRequest{Version: 9, Acks: 2, Topics: []kmsg.ProduceRequestTopic{toPartition("orders", 0, oneRecord("k", "v"))}},
			21,
		},
		{
			"a batch over the limit",
			&kmsg.ProduceRequest{Version: 9, Acks: -1, Topics: []kmsg.ProduceRequestTopic{toPartition("orders", 0, oneRecord("k", strings.Repeat("v", 300)))}},
			10,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := startBroker(t, nil, func(cfg *engine.Config) { cfg.MaxMessageBytes = 200 })
			client := dial(t, b)
			createTopic(ctx, t, client, "orders", 1)
			resp := ask[*kmsg.ProduceResponse](ctx, t, client, c.req)
			if p := resp.Topics[0].Partitions[0]; p.ErrorCode != c.want || p.BaseOffset != -1 || p.ErrorMessage == nil {
				t.Errorf("error %d, want %d: %+v", p.ErrorCode, c.want, p)
			}
			if got := valuesIn(t, fetch(ctx, t, client, 12, "orders", 0, 0, fetchOptions{maxWait: 10 * time.Millisecond}).RecordBatches); len(got) != 0 {
				t.Errorf("the topic holds %q", got)
			}
		})
	}
}

// A producer that asks for no acknowledgements gets none, and its records
// are in all the same. A failed append of that kind closes the connection,
// which is the one way the producer is told.
func TestProduceWithoutAcks(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)

	if err := c.Send(&kmsg.ProduceRequest{Version: 9, Acks: 0, Topics: []kmsg.ProduceRequestTopic{toPartition("orders", 0, oneRecord("k", "v"))}}); err != nil {
		t.Fatalf("send: %v", err)
	}
	// No answer came for it: the next answer is to the next request, and
	// it reads as one.
	ask[*kmsg.ApiVersionsResponse](ctx, t, c, &kmsg.ApiVersionsRequest{})
	if got := valuesIn(t, fetch(ctx, t, c, 12, "orders", 0, 0, fetchOptions{}).RecordBatches); !slices.Equal(got, []string{"v"}) {
		t.Errorf("the topic holds %q", got)
	}

	if err := c.Send(&kmsg.ProduceRequest{Version: 9, Acks: 0, Topics: []kmsg.ProduceRequestTopic{toPartition("missing", 0, oneRecord("k", "v"))}}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if _, err := c.Request(ctx, &kmsg.ApiVersionsRequest{}); err == nil {
		t.Error("the connection stayed open after a failed append")
	}
}

func TestInitProducerID(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	resp := ask[*kmsg.InitProducerIDResponse](ctx, t, c, &kmsg.InitProducerIDRequest{Version: 2})
	if resp.ErrorCode != 0 || resp.ProducerID < 0 || resp.ProducerEpoch != 0 {
		t.Errorf("InitProducerID: %+v", resp)
	}
	// A transactional producer has no coordinator here to vouch for it,
	// and is told so rather than given an id.
	txn := ask[*kmsg.InitProducerIDResponse](ctx, t, c, &kmsg.InitProducerIDRequest{Version: 2, TransactionalID: ptr("tx")})
	if txn.ErrorCode != 53 || txn.ProducerID != -1 || txn.ProducerEpoch != -1 {
		t.Errorf("InitProducerID with a transactional id: %+v", txn)
	}
}

// An idempotent producer is answered for a batch it sends again as it was
// the first time, which is what tells it that the batch is in the log.
func TestIdempotentProducer(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)

	init := ask[*kmsg.InitProducerIDResponse](ctx, t, c, &kmsg.InitProducerIDRequest{Version: 2})
	if init.ErrorCode != 0 {
		t.Fatalf("InitProducerID: %+v", init)
	}
	id := init.ProducerID

	steps := []struct {
		name       string
		epoch      int16
		sequence   int32
		value      string
		wantCode   int16
		wantOffset int64
		wantLog    []string
	}{
		{"the first batch", 0, 0, "a", 0, 0, []string{"a"}},
		{"the same batch again, as a retry sends it", 0, 0, "a", 0, 0, []string{"a"}},
		{"the next in sequence", 0, 1, "b", 0, 1, []string{"a", "b"}},
		{"one out of sequence", 0, 5, "c", 45, -1, []string{"a", "b"}},
		{"a new epoch starts the sequence over", 1, 0, "c", 0, 2, []string{"a", "b", "c"}},
		{"the epoch that was superseded", 0, 0, "d", 47, -1, []string{"a", "b", "c"}},
	}
	for _, s := range steps {
		got := produce(ctx, t, c, 9, "orders", 0, idempotentRecord(id, s.epoch, s.sequence, s.value))
		if got.ErrorCode != s.wantCode || got.BaseOffset != s.wantOffset {
			t.Errorf("%s: %+v, want error %d at offset %d", s.name, got, s.wantCode, s.wantOffset)
		}
		if have := valuesIn(t, fetch(ctx, t, c, 12, "orders", 0, 0, fetchOptions{}).RecordBatches); !slices.Equal(have, s.wantLog) {
			t.Errorf("%s: the log holds %q, want %q", s.name, have, s.wantLog)
		}
	}
}

// A record's timestamp is not judged against the clock until a topic limits
// it, as in Kafka: a topic's message.timestamp.after.max.ms refuses one
// stamped too far ahead, and one stamped long ahead of a topic that limits
// nothing is taken, with the timestamp the producer gave it.
func TestProduceJudgesATimestampByTheTopic(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "any", 1)
	const limit = "message.timestamp.after.max.ms"
	made := ask[*kmsg.CreateTopicsResponse](ctx, t, c, &kmsg.CreateTopicsRequest{Topics: []kmsg.CreateTopicsRequestTopic{
		{Topic: "hour", NumPartitions: 1, ReplicationFactor: 1, Configs: []kmsg.CreateTopicsRequestTopicConfig{{Name: limit, Value: ptr("3600000")}}},
		{Topic: "bad", NumPartitions: 1, ReplicationFactor: 1, Configs: []kmsg.CreateTopicsRequestTopicConfig{{Name: limit, Value: ptr("-1")}}},
	}})
	if codes(made.Topics)[0] != 0 || codes(made.Topics)[1] != 40 {
		t.Errorf("the topics were made with errors %v, want 0 and 40", codes(made.Topics))
	}
	ahead := time.Now().Add(17 * 24 * time.Hour).UnixMilli()

	if got := produce(ctx, t, c, 9, "any", 0, records("k", ahead, "v")); got.ErrorCode != 0 || got.LogAppendTime != -1 {
		t.Errorf("a record 17 days ahead on a topic that limits nothing: %+v, want it taken with the producer's timestamp", got)
	}
	if got := produce(ctx, t, c, 9, "hour", 0, records("k", ahead, "v")); got.ErrorCode != 32 || got.ErrorMessage == nil || !strings.Contains(*got.ErrorMessage, "more than 1h0m0s ahead") {
		t.Errorf("a record 17 days ahead on a topic that limits an hour: %+v, want error 32 saying how far ahead it is", got)
	}
	if got := produce(ctx, t, c, 9, "hour", 0, oneRecord("k", "v")); got.ErrorCode != 0 || got.BaseOffset != 0 {
		t.Errorf("a record stamped now on the topic that limits an hour: %+v, want it taken at offset 0", got)
	}
}

// A broker set to LogAppendTime stamps every topic that says nothing of its
// own: what such a topic gets is the producer's timestamp replaced by the
// log's, where a topic that says CreateTime keeps it.
func TestProduceIsStampedLogAppendTimeByTheBroker(t *testing.T) {
	b := startBroker(t, nil, func(cfg *engine.Config) { cfg.TimestampType = record.LogAppendTime })
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "any", 1)
	ask[*kmsg.CreateTopicsResponse](ctx, t, c, &kmsg.CreateTopicsRequest{Topics: []kmsg.CreateTopicsRequestTopic{
		{Topic: "own", NumPartitions: 1, ReplicationFactor: 1, Configs: []kmsg.CreateTopicsRequestTopicConfig{{Name: "message.timestamp.type", Value: ptr("CreateTime")}}},
	}})

	before := time.Now().UnixMilli()
	if got := produce(ctx, t, c, 9, "any", 0, records("k", 5, "v")); got.ErrorCode != 0 || got.LogAppendTime < before || got.LogAppendTime > time.Now().UnixMilli() {
		t.Errorf("a record stamped 5 on a topic that says nothing of its type: %+v, want it stamped now by the log", got)
	}
	if got := produce(ctx, t, c, 9, "own", 0, oneRecord("k", "v")); got.ErrorCode != 0 || got.LogAppendTime != -1 {
		t.Errorf("a record on a topic that says CreateTime: %+v, want the producer's timestamp kept", got)
	}
}
