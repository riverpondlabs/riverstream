package engine

import (
	"context"
	stderrors "errors"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/engine/coordinator"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store/mem"
)

// newEngine returns an engine over an empty in-memory backend. A zero field
// of the config takes its default.
func newEngine(t *testing.T, cfg Config) (*Engine, context.Context) {
	t.Helper()
	e, err := New(cfg, mem.New())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return e, context.Background()
}

// key returns a batch of one record.
func one(key, value string) *record.Batch {
	return mustBuild(record.NewBuilder().Add(0, 0, []byte(key), []byte(value), nil), 0, 1000)
}

// idempotentOne returns a batch of one record from an idempotent producer.
func idempotentOne(producerID int64, epoch int16, sequence int32, value string) *record.Batch {
	return mustBuild(record.NewBuilder().SetProducer(producerID, epoch, sequence).Add(0, 0, nil, []byte(value), nil), 0, 1000)
}

// stamped is one with its record's timestamp.
func stamped(ts int64, key, value string) *record.Batch {
	return mustBuild(record.NewBuilder().Add(0, 0, []byte(key), []byte(value), nil), 0, ts)
}

func mustBuild(b *record.Builder, base, ts int64) *record.Batch {
	batch, err := b.Build(base, ts)
	if err != nil {
		panic(err)
	}
	return batch
}

// create creates a stream and fails the test if it cannot.
func create(ctx context.Context, t *testing.T, e *Engine, name string, partitions int32, config map[string]string) domain.Stream {
	t.Helper()
	stream, err := e.CreateStream(ctx, CreateStreamRequest{Name: name, Partitions: partitions, Config: config})
	if err != nil {
		t.Fatalf("CreateStream(%s): %v", name, err)
	}
	return stream
}

// produce appends batches to a partition and fails the test unless every one
// of them is taken, and returns the results.
func produce(ctx context.Context, t *testing.T, e *Engine, stream string, partition int32, batches ...*record.Batch) []PartitionResult {
	t.Helper()
	req := ProduceRequest{Streams: []ProduceStream{{Name: stream}}}
	for _, b := range batches {
		req.Streams[0].Partitions = append(req.Streams[0].Partitions, ProducePartition{Partition: partition, Batches: []*record.Batch{b}})
	}
	results := e.Produce(ctx, req)[0].Partitions
	for i, r := range results {
		if r.Err != nil {
			t.Fatalf("Produce(%s/%d) batch %d: %v", stream, partition, i, r.Err)
		}
	}
	return results
}

// read returns the records of a partition from an offset, without waiting.
func read(ctx context.Context, t *testing.T, e *Engine, stream string, partition int32, from int64) ([]record.Record, readPartition) {
	t.Helper()
	got := e.Fetch(ctx, FetchRequest{Streams: []FetchStream{{Name: stream, Partitions: []FetchPartition{{Partition: partition, Offset: from, MaxBytes: 1 << 30}}}}})
	defer got.Close()
	p := readAll(ctx, t, got.Streams[0].Partitions[0])
	if p.Err != nil {
		t.Fatalf("Fetch(%s/%d) from %d: %v", stream, partition, from, p.Err)
	}
	var records []record.Record
	for _, b := range p.Batches {
		rs, err := b.Records()
		if err != nil {
			t.Fatalf("records of the batch at %d: %v", b.BaseOffset(), err)
		}
		records = append(records, rs...)
	}
	return records, p
}

// values returns the values of records, as strings.
func values(records []record.Record) []string {
	out := make([]string, len(records))
	for i, r := range records {
		out[i] = string(r.Value)
	}
	return out
}

// offsets returns the offsets of records.
func offsets(records []record.Record) []int64 {
	out := make([]int64, len(records))
	for i, r := range records {
		out[i] = r.Offset
	}
	return out
}

// watermarks returns a partition's log start and end offsets.
func watermarks(ctx context.Context, t *testing.T, e *Engine, stream string, partition int32) (int64, int64) {
	t.Helper()
	w, err := e.store.Watermarks(ctx, domain.PartitionRef{Stream: stream, Partition: partition})
	if err != nil {
		t.Fatalf("Watermarks(%s/%d): %v", stream, partition, err)
	}
	return w.LogStartOffset, w.LogEndOffset
}

func TestNewTakesDefaultsAndRefusesNonsense(t *testing.T) {
	cfg := DefaultConfig()
	// Nothing limits how far a record's timestamp may be from the clock,
	// and the producer's is kept, as in Kafka.
	if cfg.DefaultPartitions != 1 || cfg.MaxMessageBytes != 1048588 || cfg.Retention != 7*24*time.Hour || cfg.MaxTimestampSkew >= 0 || cfg.MaxTimestampLag >= 0 || cfg.TimestampType != record.CreateTime || cfg.MaxFetchBytes != 57671680 {
		t.Errorf("DefaultConfig = %+v", cfg)
	}

	// A zero field takes its default.
	e, err := New(Config{}, mem.New())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// The logger does not compare, and is the engine's own either way.
	if got, want := withoutLogger(e.Config()), withoutLogger(cfg); got != want {
		t.Errorf("the engine's config is %+v, want %+v", got, want)
	}
	if e.store == nil {
		t.Error("the engine lost its store")
	}

	if _, err := New(Config{}, nil); err == nil {
		t.Error("New without a store did not fail")
	}
	for name, cfg := range map[string]Config{
		"negative partitions":           {DefaultPartitions: -1},
		"negative max message":          {MaxMessageBytes: -1},
		"a timestamp type there is not": {TimestampType: record.LogAppendTime + 1},
		"negative decoded limit":        {MaxDecodedBytes: -1},
		"negative interval":             {MaintenanceInterval: -1},
		"negative vacuum period":        {VacuumInterval: -1},
		"negative vacuum room":          {VacuumMinReclaim: -1},
		"negative fetch wait":           {MaxFetchWait: -1},
		"negative fetch bytes":          {MaxFetchBytes: -1},
	} {
		if _, err := New(cfg, mem.New()); err == nil {
			t.Errorf("New did not refuse a %s", name)
		}
	}
}

// withoutLogger returns the config without its logger, which does not
// compare.
func withoutLogger(c Config) Config {
	c.Logger = nil
	return c
}

func TestValidateStreamName(t *testing.T) {
	for _, name := range []string{"orders", "a.b-c_d", "orders-2024", "__consumer_offsets", "x", "0"} {
		if err := ValidateStreamName(name); err != nil {
			t.Errorf("ValidateStreamName(%q) = %v, want nil", name, err)
		}
	}
	for name, want := range map[string]errors.Code{
		"":            errors.InvalidStreamName,
		".":           errors.InvalidStreamName,
		"..":          errors.InvalidStreamName,
		"orders/2024": errors.InvalidStreamName,
		"orders 2024": errors.InvalidStreamName,
		"orders:2024": errors.InvalidStreamName,
		"订单":          errors.InvalidStreamName,
		strings.Repeat("a", MaxStreamNameLength+1): errors.InvalidStreamName,
	} {
		if err := ValidateStreamName(name); !stderrors.Is(err, want) {
			t.Errorf("ValidateStreamName(%q) = %v, want %v", name, err, want)
		}
	}
	// The longest name there can be is fine.
	if err := ValidateStreamName(strings.Repeat("a", MaxStreamNameLength)); err != nil {
		t.Errorf("ValidateStreamName of the longest name = %v, want nil", err)
	}
}

func TestTheEngineRunsACoordinator(t *testing.T) {
	e, ctx := newEngine(t, Config{})
	if e.Coordinator() == nil {
		t.Fatal("the engine has no coordinator")
	}
	groups, err := e.Coordinator().List(ctx, nil)
	if err != nil || len(groups) != 0 {
		t.Errorf("the coordinator lists %+v, %v; want no group", groups, err)
	}
	// The coordinator's settings are part of the engine's, and a bad one
	// is caught before the engine runs.
	if _, err := New(Config{Coordinator: coordinator.Config{MinSessionTimeout: time.Minute, MaxSessionTimeout: time.Second}}, mem.New()); err == nil {
		t.Error("New did not refuse a coordinator that cannot be")
	}
}
