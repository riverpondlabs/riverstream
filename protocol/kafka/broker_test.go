package kafka_test

import (
	"context"
	"crypto/tls"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// testBroker is a Kafka server over the in-memory backend, listening on a
// local port for a test to talk to.
type testBroker struct {
	addr   string
	engine *engine.Engine
	// store is the backend the broker keeps everything in.
	store store.Store
}

// quiet is the logger the test brokers say nothing to.
func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// startBroker starts a broker, with the authenticator and the engine
// settings a test wants. It is stopped with the test.
func startBroker(t *testing.T, with auth.Authenticator, configure func(*engine.Config)) *testBroker {
	t.Helper()
	return startServer(t, kafka.Config{ClusterID: "test-cluster", Auth: with, Logger: quiet()}, mem.New(), nil, configure)
}

// startServer starts a broker speaking the server config, over an engine on
// the backend, behind TLS where there is one, with the engine settings a
// test wants. It is stopped with the test.
func startServer(t *testing.T, cfg kafka.Config, backend store.Store, tlsCfg *tls.Config, configure func(*engine.Config)) *testBroker {
	t.Helper()
	engineCfg := engine.Config{Logger: quiet()}
	if configure != nil {
		configure(&engineCfg)
	}
	e, err := engine.New(engineCfg, backend)
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}
	s, err := kafka.New(cfg, e)
	if err != nil {
		t.Fatalf("kafka.New: %v", err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if tlsCfg != nil {
		// The handshake is made as the connection is read, before the
		// protocol's first byte of it is.
		l = tls.NewListener(l, tlsCfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = protocol.Serve(ctx, l, s, protocol.ServeConfig{})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return &testBroker{addr: l.Addr().String(), engine: e, store: backend}
}

// dial connects a client to the broker, closed with the test.
func dial(t *testing.T, b *testBroker) *kafkaclient.Client {
	t.Helper()
	c, err := kafkaclient.Dial(context.Background(), b.addr)
	if err != nil {
		t.Fatalf("dial %s: %v", b.addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// rawConn is a connection to the broker that a test writes frames to by
// hand, for what no client would write. It is closed with the test.
func rawConn(t *testing.T, b *testBroker) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", b.addr)
	if err != nil {
		t.Fatalf("dial %s: %v", b.addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// send writes bytes to the connection as a frame.
func send(t *testing.T, conn net.Conn, frame []byte) {
	t.Helper()
	if err := protocol.Framed(frame).Write(conn, protocol.FrameLimits{}); err != nil {
		t.Fatalf("write a frame: %v", err)
	}
}

// receive reads a frame from the connection, and says whether one came. A
// connection that was closed has none.
func receive(t *testing.T, conn net.Conn) ([]byte, bool) {
	t.Helper()
	frame, err := protocol.ReadFrame(conn, nil, protocol.FrameLimits{MaxBytes: 1 << 20, Timeout: 5 * time.Second})
	if err != nil {
		return nil, false
	}
	return frame, true
}

// ask sends a request and returns the answer, read as the response P.
func ask[P kmsg.Response](ctx context.Context, t *testing.T, c *kafkaclient.Client, req kmsg.Request) P {
	t.Helper()
	resp, err := c.Request(ctx, req)
	if err != nil {
		t.Fatalf("%s version %d: %v", kmsg.NameForKey(req.Key()), req.GetVersion(), err)
	}
	out, ok := resp.(P)
	if !ok {
		t.Fatalf("%s version %d: the answer came as %T", kmsg.NameForKey(req.Key()), req.GetVersion(), resp)
	}
	return out
}

// batchOf is a record batch of the values, each a record of its own with
// the key, stamped with the base time and a millisecond more per record.
func batchOf(key string, base int64, values ...string) *record.Batch {
	b := record.NewBuilder()
	for i, value := range values {
		b.Add(int32(i), int64(i), []byte(key), []byte(value), nil)
	}
	batch, err := b.Build(0, base)
	if err != nil {
		panic(err)
	}
	return batch
}

// records is batchOf, as a producer sends it.
func records(key string, base int64, values ...string) []byte {
	return batchOf(key, base, values...).Bytes()
}

// oneRecord is a record batch of one record, stamped now.
func oneRecord(key, value string) []byte {
	return records(key, time.Now().UnixMilli()-1000, value)
}

// idempotentRecord is a record batch of one record from an idempotent
// producer, numbered with the sequence.
func idempotentRecord(producerID int64, epoch int16, sequence int32, value string) []byte {
	batch, err := record.NewBuilder().SetProducer(producerID, epoch, sequence).Add(0, 0, nil, []byte(value), nil).Build(0, time.Now().UnixMilli()-1000)
	if err != nil {
		panic(err)
	}
	return batch.Bytes()
}

// createTopic makes a topic through the protocol, with as many partitions
// and no other config.
func createTopic(ctx context.Context, t *testing.T, c *kafkaclient.Client, name string, partitions int32) {
	t.Helper()
	resp := ask[*kmsg.CreateTopicsResponse](ctx, t, c, &kmsg.CreateTopicsRequest{
		Topics: []kmsg.CreateTopicsRequestTopic{{Topic: name, NumPartitions: partitions, ReplicationFactor: 1}},
	})
	if resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("CreateTopics(%s): error %d", name, resp.Topics[0].ErrorCode)
	}
}

// produce sends batches to a topic's partition, at the request's version,
// and returns the partition's answer.
func produce(ctx context.Context, t *testing.T, c *kafkaclient.Client, version int16, topic string, partition int32, batches ...[]byte) kmsg.ProduceResponseTopicPartition {
	t.Helper()
	resp := ask[*kmsg.ProduceResponse](ctx, t, c, &kmsg.ProduceRequest{
		Version: version,
		Acks:    -1,
		Topics:  []kmsg.ProduceRequestTopic{toPartition(topic, partition, batches...)},
	})
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("Produce: the answer has %d topics", len(resp.Topics))
	}
	return resp.Topics[0].Partitions[0]
}

// fetchOptions is how a test wants a fetch made, beyond what it reads.
type fetchOptions struct {
	// maxWait is how long the read may wait for records. The default is
	// long enough for a test to produce some.
	maxWait time.Duration
	// minBytes is how much the read waits for. The default is the first
	// record.
	minBytes int32
	// partitionBytes and requestBytes bound what comes back. Zero is the
	// generous default.
	partitionBytes, requestBytes int32
}

// fetch reads a partition from the offset, at the request's version, and
// returns the partition's answer.
func fetch(ctx context.Context, t *testing.T, c *kafkaclient.Client, version int16, topic string, partition int32, offset int64, opts fetchOptions) kmsg.FetchResponseTopicPartition {
	t.Helper()
	if opts.maxWait == 0 {
		opts.maxWait = 5 * time.Second
	}
	if opts.minBytes == 0 {
		opts.minBytes = 1
	}
	if opts.partitionBytes == 0 {
		opts.partitionBytes = 1 << 20
	}
	if opts.requestBytes == 0 {
		opts.requestBytes = 1 << 20
	}
	resp := ask[*kmsg.FetchResponse](ctx, t, c, &kmsg.FetchRequest{
		Version:       version,
		ReplicaID:     -1,
		MaxWaitMillis: int32(opts.maxWait.Milliseconds()),
		MinBytes:      opts.minBytes,
		MaxBytes:      opts.requestBytes,
		Topics: []kmsg.FetchRequestTopic{{
			Topic: topic,
			Partitions: []kmsg.FetchRequestTopicPartition{{
				Partition:         partition,
				FetchOffset:       offset,
				PartitionMaxBytes: opts.partitionBytes,
			}},
		}},
	})
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("Fetch: the answer has %d topics", len(resp.Topics))
	}
	if resp.Topics[0].Topic != topic || resp.ErrorCode != 0 {
		t.Errorf("Fetch: topic %q, error %d", resp.Topics[0].Topic, resp.ErrorCode)
	}
	return resp.Topics[0].Partitions[0]
}

// batchesIn parses the batches of a fetch answer's records, in order.
func batchesIn(t *testing.T, data []byte) []*record.Batch {
	t.Helper()
	var batches []*record.Batch
	for len(data) > 0 {
		batch, rest, err := record.ParseFirst(data)
		if err != nil {
			t.Fatalf("a fetched batch does not parse: %v", err)
		}
		batches = append(batches, batch)
		data = rest
	}
	return batches
}

// valuesIn are the values of every record of every batch, in order.
func valuesIn(t *testing.T, data []byte) []string {
	t.Helper()
	var out []string
	for _, batch := range batchesIn(t, data) {
		list, err := batch.Records()
		if err != nil {
			t.Fatalf("records: %v", err)
		}
		for _, r := range list {
			out = append(out, string(r.Value))
		}
	}
	return out
}

// messageSetOf is a message set of the format the magic names, of the
// values, one message a record with the key, each stamped a millisecond
// after the last: what a producer of the versions before batches sends.
func messageSetOf(magic byte, key string, base int64, values ...string) []byte {
	set, err := record.AppendMessageSets(nil, []*record.Batch{batchOf(key, base, values...)}, magic)
	if err != nil {
		panic(err)
	}
	return set
}

// messagesIn are the values of every message of the message sets a fetch
// answer carries, in order.
func messagesIn(t *testing.T, data []byte) []string {
	t.Helper()
	batches, err := record.ParseMessageSets(data)
	if err != nil {
		t.Fatalf("fetched message sets do not parse: %v", err)
	}
	var out []string
	for _, batch := range batches {
		list, err := batch.Records()
		if err != nil {
			t.Fatalf("records: %v", err)
		}
		for _, r := range list {
			out = append(out, string(r.Value))
		}
	}
	return out
}

// ptr returns a pointer to the string.
func ptr(s string) *string {
	return &s
}
