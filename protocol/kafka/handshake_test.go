package kafka_test

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// apiVersions is the broker's answer to an ApiVersions request at the
// version, asked on a client of its own, since an answer may end the
// connection.
func apiVersions(t *testing.T, b *testBroker, version int16) *kmsg.ApiVersionsResponse {
	t.Helper()
	c := dial(t, b)
	return ask[*kmsg.ApiVersionsResponse](context.Background(), t, c, &kmsg.ApiVersionsRequest{Version: version})
}

// versionsOf is the range of versions an ApiVersions answer gives a key.
func versionsOf(resp *kmsg.ApiVersionsResponse, key kmsg.Key) (first, last int16, ok bool) {
	for _, k := range resp.ApiKeys {
		if k.ApiKey == int16(key) {
			return k.MinVersion, k.MaxVersion, true
		}
	}
	return 0, 0, false
}

func TestApiVersions(t *testing.T) {
	b := startBroker(t, nil, nil)
	// Every version a client may ask in, flexible and not.
	for _, version := range []int16{0, 1, 2, 3, 4} {
		resp := apiVersions(t, b, version)
		if resp.ErrorCode != 0 {
			t.Fatalf("version %d: error %d", version, resp.ErrorCode)
		}
		if !slices.IsSortedFunc(resp.ApiKeys, func(a, b kmsg.ApiVersionsResponseApiKey) int {
			return int(a.ApiKey) - int(b.ApiKey)
		}) {
			t.Errorf("version %d: the keys are not by key", version)
		}
		for _, want := range []struct {
			key      kmsg.Key
			min, max int16
		}{
			{kmsg.ApiVersions, 0, 4},
			{kmsg.SASLHandshake, 0, 1},
			{kmsg.Metadata, 0, 12},
			{kmsg.DescribeLogDirs, 0, 4},
			{kmsg.Produce, 0, 12},
			{kmsg.Fetch, 0, 12},
			{kmsg.ListOffsets, 0, 6},
			{kmsg.JoinGroup, 0, 9},
			{kmsg.OffsetCommit, 0, 9},
			{kmsg.OffsetFetch, 0, 9},
			{kmsg.FindCoordinator, 0, 3},
			{kmsg.ListGroups, 0, 4},
		} {
			first, last, ok := versionsOf(resp, want.key)
			if !ok || first != want.min || last != want.max {
				t.Errorf("version %d: %s is %d to %d, want %d to %d", version, kmsg.NameForKey(int16(want.key)), first, last, want.min, want.max)
			}
		}
		// What the broker does not answer, it does not offer: the next
		// generation of consumer groups, transactions, and what it
		// speaks too old a client for.
		for _, key := range []kmsg.Key{kmsg.ConsumerGroupHeartbeat, kmsg.ConsumerGroupDescribe, kmsg.AddPartitionsToTxn, kmsg.TxnOffsetCommit, kmsg.CreatePartitions, kmsg.AlterConfigs, kmsg.OffsetDelete} {
			if _, _, ok := versionsOf(resp, key); ok {
				t.Errorf("version %d: offers %s", version, kmsg.NameForKey(int16(key)))
			}
		}
	}
}

// A version the broker does not speak is answered with the one range of
// ApiVersions there is, in the shape Kafka writes such an answer in (KIP-511):
// the header that never is flexible, and the body in version 0. The
// connection stays for the client to ask again in that version.
func TestApiVersionsUnsupported(t *testing.T) {
	b := startBroker(t, nil, nil)
	// On the wire: kgo, which Redpanda Console and kaf are built on, asks
	// in version 5 first and reads the answer as version 0.
	conn := rawConn(t, b)
	req := &kmsg.ApiVersionsRequest{Version: 5}
	frame := []byte{0, 18, 0, 5, 0, 0, 0, 7, 0, 11}
	frame = append(frame, "riverstream"...)
	frame = append(frame, 0)
	frame = append(frame, req.AppendTo(nil)...)
	send(t, conn, frame)
	answer, ok := receive(t, conn)
	if !ok {
		t.Fatal("the broker did not answer")
	}
	want := []byte{0, 0, 0, 7, 0, 35, 0, 0, 0, 1, 0, 18, 0, 0, 0, 4}
	if !bytes.Equal(answer, want) {
		t.Errorf("the answer is % x, want a plain header then a version 0 body: % x", answer, want)
	}

	// A version the broker does speak has a flexible body, and still the
	// header that never is flexible: the body reads straight after the
	// correlation id.
	req = &kmsg.ApiVersionsRequest{Version: 4}
	frame = []byte{0, 18, 0, 4, 0, 0, 0, 8, 0, 11}
	frame = append(frame, "riverstream"...)
	frame = append(frame, 0)
	frame = append(frame, req.AppendTo(nil)...)
	send(t, conn, frame)
	answer, ok = receive(t, conn)
	if !ok {
		t.Fatal("the broker did not answer")
	}
	supported := kmsg.NewApiVersionsResponse()
	supported.Version = 4
	if err := supported.ReadFrom(answer[4:]); err != nil || supported.ErrorCode != 0 || len(supported.ApiKeys) == 0 {
		t.Errorf("version 4: error %d with %d keys, err %v", supported.ErrorCode, len(supported.ApiKeys), err)
	}
	_ = conn.Close()

	c := dial(t, b)
	resp, err := c.Request(context.Background(), &kmsg.ApiVersionsRequest{Version: 5})
	if err != nil {
		t.Fatalf("ApiVersions version 5: %v", err)
	}
	versions := resp.(*kmsg.ApiVersionsResponse)
	if versions.Version != 0 || versions.ErrorCode != 35 {
		t.Fatalf("version %d, error %d, want version 0 and error 35", versions.Version, versions.ErrorCode)
	}
	if len(versions.ApiKeys) != 1 || versions.ApiKeys[0].ApiKey != int16(kmsg.ApiVersions) || versions.ApiKeys[0].MaxVersion != 4 {
		t.Errorf("the answer offers %+v, want ApiVersions alone, to version 4", versions.ApiKeys)
	}
	if again := ask[*kmsg.ApiVersionsResponse](context.Background(), t, c, &kmsg.ApiVersionsRequest{Version: 4}); again.ErrorCode != 0 {
		t.Errorf("asking again in version 4: error %d", again.ErrorCode)
	}
}

// Produce and Fetch in a version below what the config answers are refused
// in the version they asked in, partition by partition, and the connection
// goes on: a client is told what is wrong, not cut off.
func TestLegacyVersionsRefusedInPlace(t *testing.T) {
	b := startServer(t, kafka.Config{ClusterID: "test-cluster", MinProduceVersion: 3, MinFetchVersion: 4, Logger: quiet()}, mem.New(), nil, nil)
	c := dial(t, b)
	ctx := context.Background()

	// What the broker answers is what the config names.
	versions := apiVersions(t, b, 0)
	if first, last, ok := versionsOf(versions, kmsg.Produce); !ok || first != 3 || last != 12 {
		t.Errorf("Produce is %d to %d, want 3 to 12", first, last)
	}
	if first, last, ok := versionsOf(versions, kmsg.Fetch); !ok || first != 4 || last != 12 {
		t.Errorf("Fetch is %d to %d, want 4 to 12", first, last)
	}

	createTopic(ctx, t, c, "orders", 1)
	produced := ask[*kmsg.ProduceResponse](ctx, t, c, &kmsg.ProduceRequest{
		Version: 2,
		Acks:    1,
		Topics:  []kmsg.ProduceRequestTopic{toPartition("orders", 0, oneRecord("k", "v"))},
	})
	if p := produced.Topics[0].Partitions[0]; p.ErrorCode != 35 || p.BaseOffset != -1 {
		t.Errorf("a produce in version 2 says %+v", p)
	}
	fetched := ask[*kmsg.FetchResponse](ctx, t, c, &kmsg.FetchRequest{
		Version:       2,
		ReplicaID:     -1,
		MaxWaitMillis: 10,
		MinBytes:      1,
		Topics: []kmsg.FetchRequestTopic{{Topic: "orders", Partitions: []kmsg.FetchRequestTopicPartition{
			{Partition: 0, FetchOffset: 0, PartitionMaxBytes: 1 << 20},
		}}},
	})
	if p := fetched.Topics[0].Partitions[0]; p.ErrorCode != 35 || p.HighWatermark != -1 {
		t.Errorf("a fetch in version 2 says %+v", p)
	}

	// The connection went on: it answers the next request, and the topic
	// still takes what the versions from 3 send.
	if again := ask[*kmsg.ApiVersionsResponse](ctx, t, c, &kmsg.ApiVersionsRequest{}); again.ErrorCode != 0 {
		t.Errorf("asking again: error %d", again.ErrorCode)
	}
	if got := produce(ctx, t, c, 9, "orders", 0, oneRecord("k", "kept")); got.ErrorCode != 0 || got.BaseOffset != 0 {
		t.Errorf("the topic took %+v", got)
	}

	// A producer that waits for no answer has none to be told with: the
	// connection is closed, as a failed append of its kind is.
	acked := dial(t, b)
	if err := acked.Send(&kmsg.ProduceRequest{Version: 2, Acks: 0, Topics: []kmsg.ProduceRequestTopic{toPartition("orders", 0, oneRecord("k", "v"))}}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if _, err := acked.Request(ctx, &kmsg.ApiVersionsRequest{}); err == nil {
		t.Error("the connection stayed open after an unanswered produce")
	}
}

// Any other request in a version the broker does not speak has no answer:
// the connection is closed, as it is at Kafka.
func TestUnsupportedVersionCloses(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	if _, err := c.Request(context.Background(), &kmsg.MetadataRequest{Version: 13}); err == nil {
		t.Fatal("Metadata version 13 was answered")
	}
	// The connection is over: the next request does not go through.
	if _, err := c.Request(context.Background(), &kmsg.ApiVersionsRequest{}); err == nil {
		t.Fatal("the connection stayed open")
	}
	// The broker is not: it answers the next client.
	if resp := apiVersions(t, b, 0); resp.ErrorCode != 0 {
		t.Errorf("the broker is not answering: error %d", resp.ErrorCode)
	}
}

// A request of a kind the broker does not answer, or one that is not
// written as the protocol says, has no answer either: the connection is
// closed.
func TestUnanswerableCloses(t *testing.T) {
	cases := []struct {
		name  string
		frame []byte
	}{
		{"a key the broker does not answer", []byte{0, 123, 0, 0, 0, 0, 0, 1, 0xFF, 0xFF}},
		{"less than a header", []byte{0, 3}},
		{"a truncated header", []byte{0, 3, 0, 0, 0, 0}},
		{"a client id past the frame", []byte{0, 3, 0, 0, 0, 0, 0, 1, 0, 9, 'x'}},
		{"a body past the frame", []byte{0, 3, 0, 0, 0, 0, 0, 1, 0xFF, 0xFF, 0, 0, 0, 9}},
		{"a version of the body past the header", []byte{0, 18, 0, 4, 0, 0, 0, 1}}, // ApiVersions v4 written without a compact client id
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			b := startBroker(t, nil, nil)
			conn := rawConn(t, b)
			send(t, conn, c.frame)
			if frame, ok := receive(t, conn); ok {
				t.Fatalf("the broker answered % x", frame)
			}
		})
	}
}

// A frame over the limit is not read: the connection is closed before the
// bytes of it arrive, so that a stranger cannot have much read.
func TestFrameOverLimitCloses(t *testing.T) {
	b := startBroker(t, nil, nil)
	conn := rawConn(t, b)
	// A length of 96 MiB and one: under the limit of 100 MiB that holds
	// once a session has authenticated, and over the 512 KiB that holds
	// until then.
	if _, err := conn.Write([]byte{0x06, 0x00, 0x00, 0x01}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if frame, ok := receive(t, conn); ok {
		t.Fatalf("the broker answered % x", frame)
	}
}
