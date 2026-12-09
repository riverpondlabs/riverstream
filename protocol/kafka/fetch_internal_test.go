package kafka

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// windowStore is a store that counts what is read of it, and the most any one
// read returned.
type windowStore struct {
	store.Store
	reads atomic.Int64
	most  atomic.Int64
}

func (s *windowStore) Read(ctx context.Context, ref domain.PartitionRef, offset int64, limit domain.ReadLimit) (domain.PartitionData, error) {
	s.reads.Add(1)
	data, err := s.Store.Read(ctx, ref, offset, limit)
	var size int64
	for _, b := range data.Batches {
		size += int64(b.Size())
	}
	s.most.Store(max(s.most.Load(), size))
	return data, err
}

// fetchStore is a store with a fetch's every kind of answer in it: a stream
// with records in some partitions and none in another, one of a batch too
// large for one window, one of many partitions, and one with nothing at all.
// The streams that are missing are asked for too.
func fetchStore(t *testing.T) (*engine.Engine, *windowStore) {
	t.Helper()
	s := &windowStore{Store: mem.New()}
	e, err := engine.New(engine.Config{}, s)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	for _, stream := range []struct {
		name       string
		partitions int32
	}{{"orders", 3}, {"wide", 40}, {"big", 1}, {"empty", 2}} {
		if _, err := e.CreateStream(ctx, engine.CreateStreamRequest{Name: stream.name, Partitions: stream.partitions}); err != nil {
			t.Fatalf("CreateStream(%s): %v", stream.name, err)
		}
	}
	batch := func(values ...string) *record.Batch {
		b := record.NewBuilder()
		for i, v := range values {
			b.Add(int32(i), int64(i), []byte("k"), []byte(v), nil)
		}
		batch, err := b.Build(0, 1000)
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		return batch
	}
	produce := func(name string, partition int32, batches ...*record.Batch) {
		t.Helper()
		results := e.Produce(ctx, engine.ProduceRequest{Streams: []engine.ProduceStream{{Name: name, Partitions: []engine.ProducePartition{{Partition: partition, Batches: batches}}}}})
		for _, r := range results[0].Partitions {
			if r.Err != nil {
				t.Fatalf("Produce(%s/%d): %v", name, partition, r.Err)
			}
		}
	}
	produce("orders", 0, batch("v0", "v1", "v2"), batch("v3"), batch("v4", "v5"))
	produce("orders", 1, batch("w0"))
	produce("empty", 1, batch("e0"))
	for p := int32(0); p < 40; p++ {
		produce("wide", p, batch(fmt.Sprintf("w%d", p)))
	}
	// Five batches of 600 KiB: two of them are more than a window, so the
	// records of the partition come in five windows.
	value := bytes.Repeat([]byte("b"), 600<<10)
	for range 5 {
		produce("big", 0, batch(string(value)))
	}
	return e, s
}

// wholeFetch is a fetch's answer as it was written before it was written as
// it is had: a kmsg.FetchResponse with every record had whole, as kmsg writes
// it at the version.
func wholeFetch(ctx context.Context, fetched *engine.Fetched, version int16) ([]byte, error) {
	defer fetched.Close()
	resp := kmsg.NewFetchResponse()
	for _, stream := range fetched.Streams {
		out := kmsg.FetchResponseTopic{Topic: stream.Name}
		for _, read := range stream.Partitions {
			entry := defaults(&kmsg.FetchResponseTopicPartition{Partition: read.Partition})
			if read.Err != nil {
				entry.ErrorCode = int16(codeOf(read.Err))
			}
			entry.HighWatermark, entry.LastStableOffset, entry.LogStartOffset = read.LogEndOffset, read.LastStableOffset, read.LogStartOffset
			if r := read.Batches(); r != nil {
				batches, err := r.ReadAll(ctx)
				if err != nil {
					return nil, err
				}
				if version < 4 {
					sets, err := record.AppendMessageSets(nil, batches, messageFormatOf(version))
					if err != nil {
						return nil, err
					}
					entry.RecordBatches = sets
				} else {
					for _, b := range batches {
						entry.RecordBatches = append(entry.RecordBatches, b.Bytes()...)
					}
				}
			}
			if entry.RecordBatches == nil {
				entry.RecordBatches = []byte{}
			}
			out.Partitions = append(out.Partitions, *entry)
		}
		resp.Topics = append(resp.Topics, out)
	}
	resp.SetVersion(version)
	return resp.AppendTo(nil), nil
}

// streamedFetch is the answer as it is written now, part by part as its body
// gives them, behind the response header of the correlation id. It fails the
// test unless the body gave what it said it would.
func streamedFetch(t *testing.T, fetched *engine.Fetched, version int16, correlationID int32) []byte {
	t.Helper()
	defer fetched.Close()
	body := &fetchBody{ctx: context.Background(), version: version, streams: fetched.Streams}
	size, err := body.measure()
	if err != nil {
		t.Fatalf("version %d: measure: %v", version, err)
	}
	head := appendResponseHeader(protocol.NewFrame(64), correlationID, version >= 12)
	out, err := append([]byte{}, head.Bytes()...), error(nil)
	for {
		piece, err := body.next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("version %d: a part of the answer: %v", version, err)
		}
		// The part is copied at once: the next is written over it.
		out = append(out, piece...)
	}
	if len(out) != len(head.Bytes())+size {
		t.Errorf("version %d: the answer came to %d bytes behind its head, and said %d", version, len(out)-len(head.Bytes()), size)
	}
	return out
}

// The fetch's answer is written by hand, a part at a time, where kmsg writes
// it whole. At every version it is the same bytes, whatever the answer holds:
// records or none, errors, one partition or many, and records that come in
// more windows than one.
func TestAStreamedFetchIsWhatKmsgWrites(t *testing.T) {
	ctx := context.Background()
	e, _ := fetchStore(t)
	const room = 1 << 30
	at := func(partition int32, offset int64) engine.FetchPartition {
		return engine.FetchPartition{Partition: partition, Offset: offset, MaxBytes: room}
	}
	partitions := func(first, last int32) []engine.FetchPartition {
		var out []engine.FetchPartition
		for p := first; p <= last; p++ {
			out = append(out, at(p, 0))
		}
		return out
	}
	for _, c := range []struct {
		name string
		req  engine.FetchRequest
	}{
		{"nothing", engine.FetchRequest{}},
		{"every kind of partition", engine.FetchRequest{MaxBytes: room, Streams: []engine.FetchStream{
			{Name: "missing", Partitions: partitions(0, 0)},
			{Name: "orders", Partitions: []engine.FetchPartition{at(0, 0), at(1, 0), at(2, 0), at(7, 0), at(0, 6), at(0, 7), at(0, 4), at(0, -1)}},
			{Name: "empty", Partitions: partitions(0, 1)},
			{Name: "wide", Partitions: partitions(0, 39)},
		}}},
		{"a read from inside a batch, many partitions, and a large one", engine.FetchRequest{MaxBytes: room, Streams: []engine.FetchStream{
			{Name: "orders", Partitions: []engine.FetchPartition{at(0, 1)}},
			{Name: "wide", Partitions: partitions(0, 39)},
			{Name: "big", Partitions: partitions(0, 0)},
		}}},
		// The first batch comes back however little room there is, and
		// nothing after it does.
		{"room for one batch", engine.FetchRequest{MaxBytes: 1, Streams: []engine.FetchStream{
			{Name: "orders", Partitions: partitions(0, 1)},
			{Name: "big", Partitions: partitions(0, 0)},
		}}},
		{"records that come in more windows than one", engine.FetchRequest{MaxBytes: room, Streams: []engine.FetchStream{{Name: "big", Partitions: partitions(0, 0)}}}},
	} {
		for version := int16(0); version <= 12; version++ {
			t.Run(fmt.Sprintf("%s/v%d", c.name, version), func(t *testing.T) {
				want, err := wholeFetch(ctx, e.Fetch(ctx, c.req), version)
				if err != nil {
					t.Fatalf("the answer had whole: %v", err)
				}
				got := streamedFetch(t, e.Fetch(ctx, c.req), version, 0x01020304)
				// The answer had whole is the frame behind its
				// response header, which is the correlation id, and
				// a tag section from version 12.
				want = append([]byte{1, 2, 3, 4}, want...)
				if version >= 12 {
					want = append([]byte{1, 2, 3, 4, 0}, want[4:]...)
				}
				if !bytes.Equal(got, want) {
					at := 0
					for at < len(got) && at < len(want) && got[at] == want[at] {
						at++
					}
					t.Errorf("the answer as it is written is %d bytes, % x...; want the %d bytes kmsg writes, % x...; they differ from byte %d: % x, want % x",
						len(got), got[:min(len(got), 32)], len(want), want[:min(len(want), 32)], at,
						got[min(at, len(got)):min(at+24, len(got))], want[min(at, len(want)):min(at+24, len(want))])
				}
			})
		}
	}
}

// The records of an answer are had from the log as the answer goes out, a
// window at a time, and never all at once. A consumer before version 4 reads
// a message set, whose length is not known until the records are made into
// one: those of a partition that comes in more windows than one are had twice,
// once to be measured and once as they are written, and a window at a time
// both times.
func TestAStreamedFetchHoldsAWindowOfTheRecords(t *testing.T) {
	ctx := context.Background()
	e, s := fetchStore(t)
	req := engine.FetchRequest{MaxBytes: 1 << 30, Streams: []engine.FetchStream{{Name: "big", Partitions: []engine.FetchPartition{{Partition: 0, MaxBytes: 1 << 30}}}}}
	for version := int16(0); version <= 12; version++ {
		s.reads.Store(0)
		s.most.Store(0)
		streamedFetch(t, e.Fetch(ctx, req), version, 7)
		want := int64(5)
		if version < 4 {
			want *= 2
		}
		if s.reads.Load() != want {
			t.Errorf("version %d: the records were had from the log %d times, want %d: a window at a time", version, s.reads.Load(), want)
		}
		if s.most.Load() > 1<<20 {
			t.Errorf("version %d: a read of the log held %d bytes, want a window's %d at the most", version, s.most.Load(), 1<<20)
		}
	}
}
