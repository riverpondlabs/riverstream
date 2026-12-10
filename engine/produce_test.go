package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	stderrors "errors"
	"hash/crc32"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// equalStrings reports whether two slices of strings are the same.
func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// withAttributes returns the batch with other attributes, and the checksum
// to match.
func withAttributes(batch *record.Batch, attrs record.Attributes) *record.Batch {
	raw := bytes.Clone(batch.Bytes())
	binary.BigEndian.PutUint16(raw[21:], uint16(attrs))
	binary.BigEndian.PutUint32(raw[17:], crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
	parsed, err := record.Parse(raw)
	if err != nil {
		panic(err)
	}
	return parsed
}

func TestProduceAppendsInOrderAndReportsOffsets(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 2, nil)

	// Several partitions in one request, each with its own offsets, and
	// the results in the order they were sent.
	req := ProduceRequest{Streams: []ProduceStream{
		{Name: "orders", Partitions: []ProducePartition{
			{Partition: 1, Batches: []*record.Batch{one("a", "1")}},
			{Partition: 0, Batches: []*record.Batch{one("b", "2")}},
			{Partition: 1, Batches: []*record.Batch{one("c", "3")}},
		}},
		{Name: "orders", Partitions: []ProducePartition{{Partition: 0, Batches: []*record.Batch{one("d", "4")}}}},
	}}
	want := [][]PartitionResult{
		{{BaseOffset: 0, LogEndOffset: 1, LogAppendTime: -1}, {BaseOffset: 0, LogEndOffset: 1, LogAppendTime: -1}, {BaseOffset: 1, LogEndOffset: 2, LogAppendTime: -1}},
		{{BaseOffset: 1, LogEndOffset: 2, LogAppendTime: -1}},
	}
	results := e.Produce(ctx, req)
	for i, stream := range results {
		if stream.Name != "orders" || len(stream.Partitions) != len(want[i]) {
			t.Fatalf("stream %d = %+v", i, stream)
		}
		for j, p := range stream.Partitions {
			if p != want[i][j] {
				t.Errorf("stream %d partition %d = %+v, want %+v", i, j, p, want[i][j])
			}
		}
	}
	if records, _ := read(ctx, t, e, "orders", 0, 0); !equalStrings(values(records), []string{"2", "4"}) {
		t.Errorf("partition 0 holds %v", values(records))
	}
	if records, _ := read(ctx, t, e, "orders", 1, 0); !equalStrings(values(records), []string{"1", "3"}) {
		t.Errorf("partition 1 holds %v", values(records))
	}
}

// A produce request has one budget for what decoding its records may occupy,
// spent over every batch it carries, rather than one budget a batch.
func TestProduceSpendsOneDecodedBudgetOverItsBatches(t *testing.T) {
	ctx := context.Background()
	batch := mustBuild(record.NewBuilder().Add(0, 0, []byte("k"), bytes.Repeat([]byte("v"), 100), nil), 0, 1000)
	_, cost, err := batch.RecordsLimitCost(1 << 20)
	if err != nil {
		t.Fatalf("RecordsLimitCost: %v", err)
	}
	e, _ := newEngine(t, Config{MaxDecodedBytes: 1 << 20, MaxDecodedBytesPerRequest: cost})
	create(ctx, t, e, "orders", 1, nil)

	// The first batch spends the request's budget, and the second has none
	// left, so neither is appended.
	result := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "orders", Partitions: []ProducePartition{{Batches: []*record.Batch{batch, batch}}}}}})[0].Partitions[0]
	if !stderrors.Is(result.Err, errors.RecordTooLarge) {
		t.Errorf("two batches in one request: err = %v, want RecordTooLarge", result.Err)
	}
	if _, end := watermarks(ctx, t, e, "orders", 0); end != 0 {
		t.Errorf("the request appended records: its log ends at %d", end)
	}

	// A request of one batch has the budget for it.
	result = e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "orders", Partitions: []ProducePartition{{Batches: []*record.Batch{batch}}}}}})[0].Partitions[0]
	if result.Err != nil || result.BaseOffset != 0 {
		t.Errorf("one batch in a request = %+v", result)
	}
}

func TestProduceReportsABatchItCannotTake(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	// The engine refuses a record stamped more than an hour ahead of its
	// clock where a stream sets no limit of its own.
	e, _ := newEngine(t, Config{MaxMessageBytes: 100, MaxDecodedBytes: 500, MaxTimestampSkew: time.Hour})
	create(ctx, t, e, "orders", 1, map[string]string{"cleanup.policy": "compact"})
	create(ctx, t, e, "plain", 1, nil)
	// A stream with a limit of its own, tighter than the engine's.
	create(ctx, t, e, "fresh", 1, map[string]string{"message.timestamp.before.max.ms": "60000"})

	large := mustBuild(record.NewBuilder().Add(0, 0, []byte("k"), bytes.Repeat([]byte("v"), 100), nil), 0, 1000)
	cases := []struct {
		name   string
		stream string
		batch  *record.Batch
		want   errors.Code
		// says is what the error says of the record, where it is checked.
		says string
	}{
		{"no batch", "plain", nil, errors.InvalidRecord, ""},
		{"too large", "plain", large, errors.RecordTooLarge, ""},
		{"too large once decoded", "plain", mustBuild(record.NewBuilder().SetCompression(record.Gzip).Add(0, 0, nil, bytes.Repeat([]byte{0}, 1000), nil), 0, 1000), errors.RecordTooLarge, ""},
		{"a base offset", "plain", mustBuild(record.NewBuilder().Add(0, 0, nil, []byte("v"), nil), 5, 1000), errors.InvalidRecord, ""},
		{"a control batch", "plain", withAttributes(one("k", "v"), 0x20), errors.InvalidRecord, ""},
		{"a transactional batch", "plain", withAttributes(one("k", "v"), 0x10), errors.InvalidRecord, ""},
		{"a reserved attribute", "plain", withAttributes(one("k", "v"), 0x40), errors.InvalidRecord, ""},
		{"a producer without a sequence", "plain", mustBuild(record.NewBuilder().SetProducer(1, 0, -1).Add(0, 0, nil, []byte("v"), nil), 0, 1000), errors.InvalidRecord, ""},
		{"a producer without an epoch", "plain", mustBuild(record.NewBuilder().SetProducer(1, -1, 0).Add(0, 0, nil, []byte("v"), nil), 0, 1000), errors.InvalidRecord, ""},
		{"a negative timestamp", "plain", stamped(-2, "k", "v"), errors.InvalidTimestamp, ""},
		{"a timestamp too far ahead", "plain", stamped(now.Add(2*time.Hour).UnixMilli(), "k", "v"), errors.InvalidTimestamp, "more than 1h0m0s ahead"},
		{"a timestamp behind by the stream's own limit", "fresh", stamped(now.Add(-30*time.Minute).UnixMilli(), "k", "v"), errors.InvalidTimestamp, "more than 1m0s behind"},
		{"no key on a compacted stream", "orders", mustBuild(record.NewBuilder().Add(0, 0, nil, []byte("v"), nil), 0, 1000), errors.InvalidRecord, ""},
		{"timestamps out of order on a compacted stream", "orders", mustBuild(record.NewBuilder().Add(0, 0, []byte("k"), []byte("v"), nil).Add(1, -5, []byte("j"), []byte("w"), nil), 0, 1000), errors.InvalidRecord, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			result := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: c.stream, Partitions: []ProducePartition{{Batches: []*record.Batch{c.batch}}}}}})[0].Partitions[0]
			if !stderrors.Is(result.Err, c.want) {
				t.Errorf("err = %v, want %v", result.Err, c.want)
			}
			if c.says != "" && !strings.Contains(result.Err.Error(), c.says) {
				t.Errorf("err = %q, want it to say %q", result.Err, c.says)
			}
			if result.BaseOffset != -1 || result.LogStartOffset != -1 || result.LogAppendTime != -1 {
				t.Errorf("a failed append reports offsets: %+v", result)
			}
		})
	}
	// None of them was appended.
	for _, stream := range []string{"orders", "plain", "fresh"} {
		if _, end := watermarks(ctx, t, e, stream, 0); end != 0 {
			t.Errorf("%s holds records: its log ends at %d", stream, end)
		}
	}

	// What is fine: timestamps out of order on a stream that is not
	// compacted, a timestamp as far ahead as the skew allows, and a record
	// with no timestamp at all, which the messages of the format before
	// batches have. Such a record is not judged against a limit behind
	// either.
	produce(ctx, t, e, "plain", 0,
		mustBuild(record.NewBuilder().Add(0, 0, []byte("k"), []byte("v"), nil).Add(1, -5, []byte("j"), []byte("w"), nil), 0, 1000),
		stamped(now.Add(time.Hour-3*time.Minute).UnixMilli(), "k", "v"),
		mustBuild(record.NewBuilder().Add(0, 0, []byte("k"), []byte("none"), nil), 0, record.NoTimestamp),
	)
	produce(ctx, t, e, "fresh", 0, mustBuild(record.NewBuilder().Add(0, 0, []byte("k"), []byte("none"), nil), 0, record.NoTimestamp))
	// A stream that sets its own limit to none takes what the engine's
	// would refuse.
	create(ctx, t, e, "anytime", 1, map[string]string{"message.timestamp.after.max.ms": "9223372036854775807"})
	produce(ctx, t, e, "anytime", 0, stamped(now.Add(24*time.Hour).UnixMilli(), "k", "v"))
	if _, end := watermarks(ctx, t, e, "anytime", 0); end != 1 {
		t.Errorf("the stream holds %d records, want the one a day ahead", end)
	}
}

// The engine's lag is a stream's where the stream sets none of its own, as
// log.message.timestamp.before.max.ms is a topic's in Kafka, and a stream's
// own word stands over it.
func TestProduceJudgesATimestampByTheEnginesLag(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{MaxTimestampLag: time.Hour})
	create(ctx, t, e, "any", 1, nil)
	create(ctx, t, e, "own", 1, map[string]string{"message.timestamp.before.max.ms": "9223372036854775807"})
	now := time.Now()

	produce(ctx, t, e, "any", 0, stamped(now.Add(-time.Hour+3*time.Minute).UnixMilli(), "k", "v"))
	result := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "any", Partitions: []ProducePartition{{Batches: []*record.Batch{stamped(now.Add(-2*time.Hour).UnixMilli(), "k", "v")}}}}}})[0].Partitions[0]
	if !stderrors.Is(result.Err, errors.InvalidTimestamp) || !strings.Contains(result.Err.Error(), "more than 1h0m0s behind") {
		t.Errorf("a record two hours behind on a stream that sets no limit: %v, want InvalidTimestamp saying more than 1h0m0s behind", result.Err)
	}
	// A stream that sets its own limit to none takes what the engine's
	// would refuse.
	produce(ctx, t, e, "own", 0, stamped(5, "k", "v"))
	if _, end := watermarks(ctx, t, e, "own", 0); end != 1 {
		t.Errorf("the stream holds %d records, want the one stamped at the epoch", end)
	}
}

// A record's timestamp is not judged against the clock until a limit is set:
// as in Kafka, one stamped long ahead of the engine's clock, or long behind
// it, is taken.
func TestProduceTakesAnyTimestampWhereNothingLimitsIt(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, nil)

	ahead := time.Now().Add(17 * 24 * time.Hour).UnixMilli()
	produce(ctx, t, e, "orders", 0, stamped(ahead, "k", "ahead"), stamped(5, "k", "behind"))
	if records, _ := read(ctx, t, e, "orders", 0, 0); len(records) != 2 || records[0].Timestamp != ahead || records[1].Timestamp != 5 {
		t.Errorf("the stream holds %+v, want the timestamps %d and 5 kept", records, ahead)
	}
}

// The engine's timestamp type is a stream's where the stream says nothing of
// its own, as log.message.timestamp.type is a topic's in Kafka, and a
// stream's own word stands over it.
func TestProduceStampsByTheEnginesTimestampType(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{TimestampType: record.LogAppendTime, MaxTimestampSkew: time.Hour})
	create(ctx, t, e, "any", 1, nil)
	create(ctx, t, e, "own", 1, map[string]string{"message.timestamp.type": "CreateTime"})

	// A stream that says nothing of its own is stamped by the log, whose
	// time replaces a producer's however far ahead it is.
	results := produce(ctx, t, e, "any", 0, stamped(time.Now().Add(24*time.Hour).UnixMilli(), "k", "v"))
	if records, fp := read(ctx, t, e, "any", 0, 0); len(records) != 1 || records[0].Timestamp != results[0].LogAppendTime || fp.Batches[0].Attributes().TimestampType() != record.LogAppendTime {
		t.Errorf("the record came back as %+v in a %v batch, want the log append time %d", records, fp.Batches[0].Attributes().TimestampType(), results[0].LogAppendTime)
	}

	// A stream that says CreateTime keeps the producer's, and has it judged.
	result := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "own", Partitions: []ProducePartition{{Batches: []*record.Batch{stamped(time.Now().Add(2*time.Hour).UnixMilli(), "k", "v")}}}}}})[0].Partitions[0]
	if !stderrors.Is(result.Err, errors.InvalidTimestamp) {
		t.Errorf("a record two hours ahead on a CreateTime stream: %+v, want InvalidTimestamp", result)
	}
}

func TestProduceAppendsTheOthersAroundABatchItCannotTake(t *testing.T) {
	ctx := context.Background()
	// The stream takes a one-record batch, and nothing larger.
	e, _ := newEngine(t, Config{MaxMessageBytes: one("a", "1").Size()})
	create(ctx, t, e, "orders", 1, nil)
	large := mustBuild(record.NewBuilder().Add(0, 0, []byte("k"), bytes.Repeat([]byte("v"), 60), nil), 0, 1000)

	results := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "orders", Partitions: []ProducePartition{
		{Batches: []*record.Batch{one("a", "1")}},
		{Batches: []*record.Batch{large}},
		{Batches: []*record.Batch{one("c", "3")}},
	}}}})[0].Partitions
	if results[0].BaseOffset != 0 || results[0].Err != nil {
		t.Errorf("the first batch: %+v", results[0])
	}
	if !stderrors.Is(results[1].Err, errors.RecordTooLarge) {
		t.Errorf("the large batch: %+v, want RecordTooLarge", results[1])
	}
	// The refused batch took no offset.
	if results[2].BaseOffset != 1 || results[2].Err != nil {
		t.Errorf("the third batch: %+v, want base offset 1", results[2])
	}
	if records, _ := read(ctx, t, e, "orders", 0, 0); !equalStrings(values(records), []string{"1", "3"}) {
		t.Errorf("the partition holds %v", values(records))
	}
}

func TestProduceStampsALogAppendTimeStream(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, map[string]string{"message.timestamp.type": "LogAppendTime"})

	before := time.Now().UnixMilli()
	// The producer's timestamps are not judged on such a stream: they
	// are replaced.
	results := produce(ctx, t, e, "orders", 0, stamped(5, "k", "v"))
	stamp := results[0].LogAppendTime
	if stamp < before || stamp > time.Now().UnixMilli() {
		t.Errorf("the log append time is %d, which is not now", stamp)
	}
	if records, fp := read(ctx, t, e, "orders", 0, 0); len(records) != 1 || records[0].Timestamp != stamp || fp.Batches[0].Attributes().TimestampType() != record.LogAppendTime {
		t.Errorf("the record came back as %+v in a %v batch, want the log append time %d", records, fp.Batches[0].Attributes().TimestampType(), stamp)
	}
}

func TestProduceAnIdempotentProducer(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, nil)

	id, epoch, err := e.InitProducerID(ctx)
	if err != nil || id < 0 || epoch != 0 {
		t.Fatalf("InitProducerID = %d, %d, %v; want an id and epoch 0", id, epoch, err)
	}
	produce(ctx, t, e, "orders", 0, idempotentOne(id, epoch, 0, "a"), idempotentOne(id, epoch, 1, "b"))

	// A batch the producer sent before is not appended again, and gets
	// the offsets of its first append.
	result := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "orders", Partitions: []ProducePartition{{Batches: []*record.Batch{idempotentOne(id, epoch, 1, "b")}}}}}})[0].Partitions[0]
	if !result.Duplicate || result.BaseOffset != 1 || result.LogEndOffset != 2 || result.Err != nil {
		t.Errorf("a retried batch: %+v, want a duplicate at offset 1", result)
	}
	// A gap in its sequence is out of order.
	result = e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "orders", Partitions: []ProducePartition{{Batches: []*record.Batch{idempotentOne(id, epoch, 5, "c")}}}}}})[0].Partitions[0]
	if !stderrors.Is(result.Err, errors.OutOfOrderSequence) {
		t.Errorf("a batch out of sequence: err = %v, want OutOfOrderSequence", result.Err)
	}
	if records, _ := read(ctx, t, e, "orders", 0, 0); !equalStrings(values(records), []string{"a", "b"}) {
		t.Errorf("the partition holds %v", values(records))
	}
}

func TestProduceToAStreamThatIsNotThere(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, nil)

	results := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{
		{Name: "missing", Partitions: []ProducePartition{{Batches: []*record.Batch{one("a", "1")}}, {Partition: 3, Batches: []*record.Batch{one("b", "2")}}}},
		{Name: "orders", Partitions: []ProducePartition{{Partition: 3, Batches: []*record.Batch{one("c", "3")}}}},
	}})
	for i, p := range results[0].Partitions {
		if !stderrors.Is(p.Err, errors.UnknownStream) {
			t.Errorf("a missing stream, partition %d: err = %v, want UnknownStream", i, p.Err)
		}
	}
	if p := results[1].Partitions[0]; !stderrors.Is(p.Err, errors.UnknownPartition) {
		t.Errorf("a missing partition: err = %v, want UnknownPartition", p.Err)
	}
}

func TestProduceMakesAStreamOnDemand(t *testing.T) {
	ctx := context.Background()

	t.Run("OnDemand", func(t *testing.T) {
		e, _ := newEngine(t, Config{AutoCreateStreamsOnProduce: true, DefaultPartitions: 2})
		results := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{
			{Name: "clicks", Partitions: []ProducePartition{{Batches: []*record.Batch{one("a", "1")}}, {Partition: 4, Batches: []*record.Batch{one("b", "2")}}}},
		}})
		if p := results[0].Partitions[0]; p.Err != nil || p.BaseOffset != 0 {
			t.Errorf("the first partition = %+v, want the batch appended at 0", p)
		}
		// The stream it made has the default partitions, and a partition
		// past them is missing on it, as on any other.
		if p := results[0].Partitions[1]; !stderrors.Is(p.Err, errors.UnknownPartition) {
			t.Errorf("a partition the new stream does not have: err = %v, want UnknownPartition", p.Err)
		}
		stream, err := e.GetStream(ctx, "clicks")
		if err != nil || stream.Partitions != 2 {
			t.Errorf("clicks = %+v, %v; want the default partitions", stream, err)
		}
		if records, _ := read(ctx, t, e, "clicks", 0, 0); !equalStrings(values(records), []string{"1"}) {
			t.Errorf("partition 0 holds %v", values(records))
		}
	})

	t.Run("AskingNothingOfTheMetadataSetting", func(t *testing.T) {
		// Each setting governs its own path: the produce path makes
		// streams although the metadata path is set to leave them
		// unmade, and the metadata path keeps to itself.
		e, _ := newEngine(t, Config{AutoCreateStreamsOnProduce: true})
		produce(ctx, t, e, "clicks", 0, one("a", "1"))
		streams, err := e.EnsureStreams(ctx, []string{"orders"})
		if err != nil || len(streams) != 0 {
			t.Errorf("EnsureStreams = %+v, %v, want nothing", streams, err)
		}
		if _, err := e.GetStream(ctx, "orders"); !stderrors.Is(err, errors.UnknownStream) {
			t.Error("the metadata path made a stream although its setting is off")
		}
	})

	t.Run("Off", func(t *testing.T) {
		e, _ := newEngine(t, Config{AutoCreateStreams: true})
		p := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "clicks", Partitions: []ProducePartition{{Batches: []*record.Batch{one("a", "1")}}}}}})[0].Partitions[0]
		if !stderrors.Is(p.Err, errors.UnknownStream) {
			t.Errorf("err = %v, want UnknownStream", p.Err)
		}
		if _, err := e.GetStream(ctx, "clicks"); !stderrors.Is(err, errors.UnknownStream) {
			t.Error("a stream was made although the engine is not set to make them on produce")
		}
	})

	t.Run("NamesAStreamCannotHave", func(t *testing.T) {
		e, _ := newEngine(t, Config{AutoCreateStreamsOnProduce: true})
		for _, name := range []string{"__consumer_offsets", "not a name"} {
			p := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: name, Partitions: []ProducePartition{{Batches: []*record.Batch{one("a", "1")}}}}}})[0].Partitions[0]
			if !stderrors.Is(p.Err, errors.UnknownStream) {
				t.Errorf("%q: err = %v, want UnknownStream", name, p.Err)
			}
			if _, err := e.GetStream(ctx, name); !stderrors.Is(err, errors.UnknownStream) {
				t.Errorf("%q was made on demand", name)
			}
		}
	})

	t.Run("ProducersOfTheSameNewStream", func(t *testing.T) {
		// Every producer that races to make the stream gets its batch in,
		// and the one that loses the race to make it makes nothing of it.
		e, _ := newEngine(t, Config{AutoCreateStreamsOnProduce: true, DefaultPartitions: 2})
		const producers = 8
		var wg sync.WaitGroup
		failed := make([]error, producers)
		for i := range producers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "clicks", Partitions: []ProducePartition{{Partition: int32(i % 2), Batches: []*record.Batch{one("a", "1")}}}}}})[0].Partitions[0]
				failed[i] = p.Err
			}()
		}
		wg.Wait()
		for i, err := range failed {
			if err != nil {
				t.Errorf("producer %d: %v", i, err)
			}
		}
		var records int64
		for _, partition := range []int32{0, 1} {
			_, end := watermarks(ctx, t, e, "clicks", partition)
			records += end
		}
		if records != producers {
			t.Errorf("the partitions hold %d records, want %d", records, producers)
		}
	})
}

// A limit of zero at a stream is none at all, where a zero at the engine is
// its default: a stream that sets message.timestamp.after.max.ms to 0 takes
// no record stamped after the engine's clock.
func TestProduceJudgesAStreamWithALimitOfZero(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "none", 1, map[string]string{"message.timestamp.after.max.ms": "0"})
	now := time.Now().UnixMilli()

	produce(ctx, t, e, "none", 0, stamped(now-int64(time.Second/time.Millisecond), "k", "before"))
	result := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "none", Partitions: []ProducePartition{{Batches: []*record.Batch{stamped(now+int64(time.Hour/time.Millisecond), "k", "v")}}}}}})[0].Partitions[0]
	if !stderrors.Is(result.Err, errors.InvalidTimestamp) || !strings.Contains(result.Err.Error(), "more than 0s ahead") {
		t.Errorf("a record stamped an hour ahead on a stream that takes none from ahead: %v, want InvalidTimestamp saying more than 0s ahead", result.Err)
	}
}
