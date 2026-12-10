package engine

import (
	"context"
	stderrors "errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

func TestCreateStream(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{DefaultPartitions: 3})

	// Without a number of partitions, the engine's default.
	stream := create(ctx, t, e, "orders", 0, map[string]string{"retention.ms": "60000"})
	if stream.Partitions != 3 || stream.ID.IsZero() {
		t.Errorf("CreateStream returned %+v, want 3 partitions and an ID", stream)
	}
	if _, end := watermarks(ctx, t, e, "orders", 2); end != 0 {
		t.Errorf("partition 2 does not exist: %v", end)
	}
	config, err := e.StreamConfig(ctx, "orders")
	if err != nil || config["retention.ms"] != "60000" || len(config) != 1 {
		t.Errorf("StreamConfig = %v, %v; want retention.ms 60000 and nothing else", config, err)
	}

	// The same name twice.
	if _, err := e.CreateStream(ctx, CreateStreamRequest{Name: "orders"}); !stderrors.Is(err, errors.StreamExists) {
		t.Errorf("creating a stream that exists: err = %v, want StreamExists", err)
	}

	for name, c := range map[string]struct {
		req  CreateStreamRequest
		want errors.Code
	}{
		"an empty name":              {CreateStreamRequest{Name: ""}, errors.InvalidStreamName},
		"an invalid name":            {CreateStreamRequest{Name: "orders/2024"}, errors.InvalidStreamName},
		"negative partitions":        {CreateStreamRequest{Name: "clicks", Partitions: -2}, errors.InvalidPartitionCount},
		"a bad retention":            {CreateStreamRequest{Name: "clicks", Config: map[string]string{"retention.ms": "soon"}}, errors.InvalidConfig},
		"a bad policy":               {CreateStreamRequest{Name: "clicks", Config: map[string]string{"cleanup.policy": "purge"}}, errors.InvalidConfig},
		"a bad timestamp type":       {CreateStreamRequest{Name: "clicks", Config: map[string]string{"message.timestamp.type": "ReceiveTime"}}, errors.InvalidConfig},
		"a bad timestamp limit":      {CreateStreamRequest{Name: "clicks", Config: map[string]string{"message.timestamp.after.max.ms": "soon"}}, errors.InvalidConfig},
		"a negative timestamp limit": {CreateStreamRequest{Name: "clicks", Config: map[string]string{"message.timestamp.before.max.ms": "-1"}}, errors.InvalidConfig},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := e.CreateStream(ctx, c.req); !stderrors.Is(err, c.want) {
				t.Errorf("err = %v, want %v", err, c.want)
			}
		})
	}
	if _, err := e.GetStream(ctx, "clicks"); !stderrors.Is(err, errors.UnknownStream) {
		t.Error("a stream that could not be created exists")
	}
}

func TestStreamSettings(t *testing.T) {
	e, _ := newEngine(t, Config{MaxMessageBytes: 1000})

	// By default a stream deletes its records after a week, takes a
	// thousand bytes, keeps the producer's timestamps, and judges them
	// against no clock.
	s, err := e.parseSettings(nil)
	if err != nil || !s.delete || s.compact || s.retention != 7*24*time.Hour || s.retentionBytes != -1 || s.maxMessageBytes != 1000 || s.timestampType != record.CreateTime || s.timestampAfterMaxMS != noTimestampLimit || s.timestampBeforeMaxMS != noTimestampLimit {
		t.Errorf("the default settings are %+v, %v", s, err)
	}

	s, err = e.parseSettings(map[string]string{
		"cleanup.policy":         "compact,delete",
		"retention.ms":           "-1",
		"retention.bytes":        "1024",
		"max.message.bytes":      "2048",
		"message.timestamp.type": "LogAppendTime",
		"some.other":             "entry",
	})
	if err != nil || !s.delete || !s.compact || s.retention >= 0 || s.retentionBytes != 1024 || s.maxMessageBytes != 2048 || s.timestampType != record.LogAppendTime {
		t.Errorf("the settings are %+v, %v", s, err)
	}

	// An entry that is set to nothing is still read: an empty policy
	// removes both, and the stream keeps nothing.
	s, err = e.parseSettings(map[string]string{"cleanup.policy": ""})
	if err != nil || s.delete || s.compact {
		t.Errorf("a stream with an empty policy is %+v, %v", s, err)
	}
}

// How far a record's timestamp may be from the clock is the stream's own
// saying, either way, and nothing limits it until the engine or the stream
// does. The engine's skew and lag stand under a stream's limits where the
// stream sets none, and Kafka's one limit from before she had one each way
// stands under whichever of the two is left at no limit. A zero at the engine
// is its default, which is no limit; a zero at the stream is none at all.
func TestStreamTimestampLimits(t *testing.T) {
	const (
		hour   = int64(time.Hour / time.Millisecond)
		none   = "9223372036854775807"
		after  = "message.timestamp.after.max.ms"
		before = "message.timestamp.before.max.ms"
		either = "message.timestamp.difference.max.ms"
	)
	for name, tc := range map[string]struct {
		skew   time.Duration
		lag    time.Duration
		config map[string]string
		after  int64
		before int64
	}{
		"nothing said":                            {after: noTimestampLimit, before: noTimestampLimit},
		"the engine's skew":                       {skew: time.Hour, after: hour, before: noTimestampLimit},
		"the engine's lag":                        {lag: time.Hour, after: noTimestampLimit, before: hour},
		"the stream's own":                        {config: map[string]string{after: "7200000", before: "60000"}, after: 2 * hour, before: 60000},
		"the engine's under the stream's":         {skew: time.Hour, lag: time.Hour, config: map[string]string{after: none, before: none}, after: noTimestampLimit, before: noTimestampLimit},
		"a limit of zero at the stream":           {config: map[string]string{after: "0"}, after: 0, before: noTimestampLimit},
		"the one limit of the two":                {config: map[string]string{either: "60000"}, after: 60000, before: 60000},
		"the one limit under the one left":        {config: map[string]string{after: "7200000", either: "60000"}, after: 2 * hour, before: 60000},
		"the one limit under the one set to none": {config: map[string]string{after: none, either: "60000"}, after: 60000, before: 60000},
		"the engine's skew over the one limit":    {skew: time.Hour, config: map[string]string{either: "7200000"}, after: hour, before: 2 * hour},
		"the engine's lag over the one limit":     {lag: time.Hour, config: map[string]string{either: "7200000"}, after: 2 * hour, before: hour},
		"the engine's both over the one limit":    {skew: time.Hour, lag: time.Hour, config: map[string]string{either: "7200000"}, after: hour, before: hour},
	} {
		t.Run(name, func(t *testing.T) {
			e, _ := newEngine(t, Config{MaxTimestampSkew: tc.skew, MaxTimestampLag: tc.lag})
			s, err := e.parseSettings(tc.config)
			if err != nil || s.timestampAfterMaxMS != tc.after || s.timestampBeforeMaxMS != tc.before {
				t.Errorf("the limits are %d and %d, %v; want %d and %d", s.timestampAfterMaxMS, s.timestampBeforeMaxMS, err, tc.after, tc.before)
			}
		})
	}
}

func TestListAndDeleteStreams(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})

	create(ctx, t, e, "orders", 1, nil)
	create(ctx, t, e, "clicks", 1, nil)
	if _, err := e.GetStreamByID(ctx, domain.ID{}); !stderrors.Is(err, errors.UnknownStream) {
		t.Errorf("a stream with no ID: err = %v, want UnknownStream", err)
	}
	orders, _ := e.GetStream(ctx, "orders")
	byID, err := e.GetStreamByID(ctx, orders.ID)
	if err != nil || byID.Name != "orders" {
		t.Errorf("GetStreamByID = %+v, %v", byID, err)
	}

	all, err := e.ListStreams(ctx, nil)
	if err != nil || len(all) != 2 {
		t.Errorf("ListStreams = %+v, %v", all, err)
	}
	some, err := e.ListStreams(ctx, []string{"clicks", "missing", "orders"})
	if err != nil || len(some) != 2 || some[0].Name != "clicks" || some[1].Name != "orders" {
		t.Errorf("ListStreams of some = %+v, %v; want clicks then orders", some, err)
	}

	if err := e.DeleteStream(ctx, "orders"); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	if _, err := e.GetStream(ctx, "orders"); !stderrors.Is(err, errors.UnknownStream) {
		t.Error("the deleted stream is still there")
	}
	if err := e.DeleteStream(ctx, "orders"); !stderrors.Is(err, errors.UnknownStream) {
		t.Errorf("deleting a stream that is not there: err = %v, want UnknownStream", err)
	}
}

func TestEnsureStreams(t *testing.T) {
	ctx := context.Background()

	t.Run("OnDemand", func(t *testing.T) {
		e, _ := newEngine(t, Config{AutoCreateStreams: true, DefaultPartitions: 2})
		create(ctx, t, e, "orders", 1, nil)

		streams, err := e.EnsureStreams(ctx, []string{"orders", "clicks", "__consumer_offsets", "not a name", "clicks"})
		if err != nil {
			t.Fatalf("EnsureStreams: %v", err)
		}
		if len(streams) != 2 || streams[0].Name != "orders" || streams[1].Name != "clicks" || streams[1].Partitions != 2 {
			t.Errorf("EnsureStreams = %+v, want orders and clicks with the default partitions", streams)
		}
		// The stream that was made on demand stays.
		clicks, err := e.GetStream(ctx, "clicks")
		if err != nil || clicks.Partitions != 2 {
			t.Errorf("clicks was not kept: %+v, %v", clicks, err)
		}
		if _, err := e.GetStream(ctx, "__consumer_offsets"); !stderrors.Is(err, errors.UnknownStream) {
			t.Error("a stream the system owns was made on demand")
		}
	})

	t.Run("Off", func(t *testing.T) {
		e, _ := newEngine(t, Config{AutoCreateStreams: false})
		streams, err := e.EnsureStreams(ctx, []string{"clicks"})
		if err != nil || len(streams) != 0 {
			t.Errorf("EnsureStreams = %+v, %v, want nothing", streams, err)
		}
		if _, err := e.GetStream(ctx, "clicks"); !stderrors.Is(err, errors.UnknownStream) {
			t.Error("a stream was made although the engine is not set to make them")
		}
	})
}

func TestAlterStreamConfig(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{MaxMessageBytes: 1 << 20})
	create(ctx, t, e, "orders", 1, map[string]string{"retention.ms": "60000"})

	// The stream takes a batch of a few hundred bytes.
	produce(ctx, t, e, "orders", 0, one("k", "v"))

	config, err := e.AlterStreamConfig(ctx, "orders", []domain.ConfigOp{
		{Name: "max.message.bytes", Op: domain.ConfigSet, Value: "10"},
		{Name: "retention.ms", Op: domain.ConfigDelete},
	})
	if err != nil || !mapsEqual(config, map[string]string{"max.message.bytes": "10"}) {
		t.Fatalf("AlterStreamConfig = %v, %v", config, err)
	}
	// And takes it no more: the settings in use follow the change.
	results := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "orders", Partitions: []ProducePartition{{Batches: []*record.Batch{one("k", "v")}}}}}})
	if err := results[0].Partitions[0].Err; !stderrors.Is(err, errors.RecordTooLarge) {
		t.Errorf("a batch over the new limit: err = %v, want RecordTooLarge", err)
	}

	// A change the engine cannot read is refused, and changes nothing.
	_, err = e.AlterStreamConfig(ctx, "orders", []domain.ConfigOp{{Name: "retention.ms", Op: domain.ConfigSet, Value: "forever"}})
	if !stderrors.Is(err, errors.InvalidConfig) {
		t.Errorf("AlterStreamConfig with a bad value: err = %v, want InvalidConfig", err)
	}
	config, err = e.StreamConfig(ctx, "orders")
	if err != nil || !mapsEqual(config, map[string]string{"max.message.bytes": "10"}) {
		t.Errorf("the refused change was stored: %v, %v", config, err)
	}

	if _, err := e.AlterStreamConfig(ctx, "missing", nil); !stderrors.Is(err, errors.UnknownStream) {
		t.Errorf("AlterStreamConfig of a stream that is not there: err = %v, want UnknownStream", err)
	}
}

// The engine reads a stream's settings once. A stream deleted through the
// store, behind the engine's back, is noticed by the next append to it, which
// fails, and from then on the engine reads the settings afresh.
func TestAStreamDeletedBehindTheEnginesBack(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, nil)
	produce(ctx, t, e, "orders", 0, one("k", "v")) // reads the settings
	if err := e.store.DeleteStream(ctx, "orders"); err != nil {
		t.Fatalf("delete behind the engine's back: %v", err)
	}

	result := e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "orders", Partitions: []ProducePartition{{Batches: []*record.Batch{one("k", "v")}}}}}})[0].Partitions[0]
	if !stderrors.Is(result.Err, errors.UnknownStream) {
		t.Fatalf("an append to the deleted stream: err = %v, want UnknownStream", result.Err)
	}
	if _, err := e.settingsOf(ctx, "orders"); !stderrors.Is(err, errors.UnknownStream) {
		t.Errorf("the engine still has the settings of a deleted stream: %v", err)
	}
}

// A stream's lock is held while the stream is asked for, and no longer. A
// client may produce to any number of names that are no stream's, and each of
// them was locked for good: the engine grew with every name a client sent.
func TestANameIsLockedOnlyWhileItIsAskedFor(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	ghost := func(name string) {
		e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: name, Partitions: []ProducePartition{{Batches: []*record.Batch{one("k", "v")}}}}}})
	}
	for i := range 100 {
		ghost(fmt.Sprintf("no-such-stream-%d", i))
	}
	if got := e.locks.taken(); got != 0 {
		t.Errorf("%d locks are held for names that are no stream's", got)
	}

	// A stream is locked while it is made, read and altered, and let go
	// with each.
	create(ctx, t, e, "orders", 1, nil)
	produce(ctx, t, e, "orders", 0, one("k", "v"))
	if _, err := e.AlterStreamConfig(ctx, "orders", []domain.ConfigOp{{Name: ConfigRetentionMS, Op: domain.ConfigSet, Value: "60000"}}); err != nil {
		t.Fatalf("AlterStreamConfig: %v", err)
	}
	if got := e.locks.taken(); got != 0 {
		t.Errorf("%d locks are held with no request in hand", got)
	}
	// Letting a lock go twice lets it go once.
	unlock := e.locks.take("orders")
	unlock()
	unlock()
	if got := e.locks.taken(); got != 0 {
		t.Errorf("a lock let go twice is %d locks", got)
	}
	if err := e.DeleteStream(ctx, "orders"); err != nil {
		t.Fatalf("DeleteStream: %v", err)
	}
	ghost("orders")
	if got := e.locks.taken(); got != 0 {
		t.Errorf("%d locks are held for a stream that was deleted", got)
	}
}

// With many requests taking and letting go one stream's lock at once, each
// lets it go, and none is left held.
func TestStreamLocksAreLetGoUnderContention(t *testing.T) {
	ctx := context.Background()
	e, _ := newEngine(t, Config{})
	create(ctx, t, e, "orders", 1, nil)

	const goroutines, each = 8, 200
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				switch g % 4 {
				case 0:
					_, _ = e.settingsOf(ctx, "orders")
				case 1:
					_, _ = e.AlterStreamConfig(ctx, "orders", []domain.ConfigOp{{Name: ConfigRetentionMS, Op: domain.ConfigSet, Value: "60000"}})
				case 2:
					appendRecord(ctx, e, "orders", 0, "k", "v")
				default:
					e.locks.take("orders")()
				}
			}
		}()
	}
	wg.Wait()
	if got := e.locks.taken(); got != 0 {
		t.Errorf("%d locks are held once every request is done", got)
	}
}

// mapsEqual reports whether two configurations have the same entries.
func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
