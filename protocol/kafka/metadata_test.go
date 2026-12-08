package kafka_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// metadataOf asks the metadata at the version for the topics, and returns
// the answer.
func metadataOf(ctx context.Context, t *testing.T, c *kafkaclient.Client, version int16, topics ...string) *kmsg.MetadataResponse {
	t.Helper()
	var wanted []kmsg.MetadataRequestTopic
	for _, topic := range topics {
		wanted = append(wanted, kmsg.MetadataRequestTopic{Topic: ptr(topic)})
	}
	return ask[*kmsg.MetadataResponse](ctx, t, c, &kmsg.MetadataRequest{Version: version, Topics: wanted})
}

func TestMetadata(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 3)
	createTopic(ctx, t, c, "__consumer_offsets", 1)

	for _, version := range []int16{0, 1, 8, 12} {
		// Nothing asked for is everything there is, in order of name.
		resp := metadataOf(ctx, t, c, version)
		var names []string
		for _, topic := range resp.Topics {
			names = append(names, *topic.Topic)
			// Every partition is led by the one broker, which is its
			// only replica.
			for _, p := range topic.Partitions {
				if p.Leader != 1 || !slices.Equal(p.Replicas, []int32{1}) || !slices.Equal(p.ISR, []int32{1}) {
					t.Errorf("version %d, %s partition %d: %+v", version, *topic.Topic, p.Partition, p)
				}
			}
		}
		if !slices.Equal(names, []string{"__consumer_offsets", "orders"}) {
			t.Errorf("version %d: the topics are %q", version, names)
		}
		// What the versions came with: which is internal from version 1,
		// the cluster from 2, and topic ids from 10.
		if version >= 1 {
			if got := resp.Topics[1]; got.IsInternal || len(got.Partitions) != 3 {
				t.Errorf("version %d: orders is %+v with %d partitions", version, got, len(got.Partitions))
			}
			if !resp.Topics[0].IsInternal {
				t.Errorf("version %d: __consumer_offsets is not told as internal", version)
			}
			if resp.ControllerID != 1 {
				t.Errorf("version %d: the controller is %d", version, resp.ControllerID)
			}
		}
		if version >= 2 && (resp.ClusterID == nil || *resp.ClusterID != "test-cluster") {
			t.Errorf("version %d: the cluster id is %v", version, resp.ClusterID)
		}
		if version >= 10 && resp.Topics[1].TopicID == ([16]byte{}) {
			t.Errorf("version %d: orders has no topic id", version)
		}
		if len(resp.Brokers) != 1 || resp.Brokers[0].NodeID != 1 || resp.Brokers[0].Host == "" || resp.Brokers[0].Port == 0 {
			t.Errorf("version %d: the brokers are %+v", version, resp.Brokers)
		}

		// What is asked for comes in the order asked, with a topic that
		// is not there refused by name.
		resp = metadataOf(ctx, t, c, version, "missing", "orders", "missing")
		if len(resp.Topics) != 3 || resp.Topics[0].ErrorCode != 3 || *resp.Topics[0].Topic != "missing" || resp.Topics[1].ErrorCode != 0 || resp.Topics[2].ErrorCode != 3 {
			t.Errorf("version %d: the topics are %+v", version, resp.Topics)
		}
	}
}

// A topic may be asked for by its id, from version 10; and an id the broker
// does not know is refused as one.
func TestMetadataByID(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)
	id := metadataOf(ctx, t, c, 12, "orders").Topics[0].TopicID

	resp := ask[*kmsg.MetadataResponse](ctx, t, c, &kmsg.MetadataRequest{Version: 12, Topics: []kmsg.MetadataRequestTopic{
		{TopicID: id},
		{TopicID: [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}},
	}})
	known, unknown := resp.Topics[0], resp.Topics[1]
	if known.ErrorCode != 0 || known.Topic == nil || *known.Topic != "orders" || known.TopicID != id {
		t.Errorf("a topic by its id: %+v", known)
	}
	// The answer to an unknown id is in the terms asked in.
	if unknown.ErrorCode != 100 || unknown.Topic != nil || len(unknown.Partitions) != 0 {
		t.Errorf("an unknown id: %+v", unknown)
	}
}

// A topic nobody made is made on demand when the broker and the client are
// both set to have it so, and refused otherwise.
func TestMetadataAutoCreatesTopics(t *testing.T) {
	for _, auto := range []bool{false, true} {
		t.Run(map[bool]string{false: "off", true: "on"}[auto], func(t *testing.T) {
			b := startBroker(t, nil, func(cfg *engine.Config) {
				cfg.AutoCreateStreams = auto
				cfg.DefaultPartitions = 5
			})
			c := dial(t, b)
			ctx := context.Background()

			resp := ask[*kmsg.MetadataResponse](ctx, t, c, &kmsg.MetadataRequest{Version: 12, AllowAutoTopicCreation: true, Topics: []kmsg.MetadataRequestTopic{{Topic: ptr("fresh")}}})
			got := resp.Topics[0]
			if auto {
				if got.ErrorCode != 0 || len(got.Partitions) != 5 {
					t.Errorf("the topic was not made with the default partitions: %+v", got)
				}
			} else if got.ErrorCode != 3 || len(got.Partitions) != 0 {
				t.Errorf("the topic was not refused: %+v", got)
			}

			// A client that does not allow it is not given a topic.
			resp = ask[*kmsg.MetadataResponse](ctx, t, c, &kmsg.MetadataRequest{Version: 12, Topics: []kmsg.MetadataRequestTopic{{Topic: ptr("other")}}})
			if got := resp.Topics[0]; got.ErrorCode != 3 {
				t.Errorf("a client that allows nothing got %+v", got)
			}
		})
	}
}

// The versions before 4 have no field to say whether a missing topic may be
// made, and the broker takes every one of them to say yes, as it did before
// the field was there to send.
func TestMetadataAutoCreatesTopicsOfOldVersions(t *testing.T) {
	for _, tc := range []struct {
		version int16
		auto    bool
		want    int16
	}{
		{0, true, 0},
		{1, true, 0},
		{3, true, 0},
		{1, false, 3},
	} {
		t.Run(fmt.Sprintf("version %d, auto %v", tc.version, tc.auto), func(t *testing.T) {
			b := startBroker(t, nil, func(cfg *engine.Config) {
				cfg.AutoCreateStreams = tc.auto
				cfg.DefaultPartitions = 5
			})
			c := dial(t, b)
			resp := metadataOf(context.Background(), t, c, tc.version, "fresh")
			if got := resp.Topics[0]; got.ErrorCode != tc.want {
				t.Errorf("error %d, want %d", got.ErrorCode, tc.want)
			}
		})
	}
}

func TestDescribeCluster(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	for _, tc := range []struct {
		version int16
		kind    int8
		want    int8
		wantErr int16
	}{
		{0, 0, 1, 0},
		{1, 1, 1, 0},
		{1, 2, 2, 0},
		{1, 7, 7, 35},
		{2, 2, 2, 0},
	} {
		resp := ask[*kmsg.DescribeClusterResponse](ctx, t, c, &kmsg.DescribeClusterRequest{Version: tc.version, EndpointType: tc.kind})
		if resp.ErrorCode != tc.wantErr {
			t.Errorf("version %d, endpoint type %d: error %d, want %d", tc.version, tc.kind, resp.ErrorCode, tc.wantErr)
		}
		if tc.wantErr != 0 {
			continue
		}
		// The broker is the controller too, and says which was asked of it.
		if resp.EndpointType != tc.want || resp.ClusterID != "test-cluster" || resp.ControllerID != 1 {
			t.Errorf("version %d, endpoint type %d: %+v", tc.version, tc.kind, resp)
		}
		if len(resp.Brokers) != 1 || resp.Brokers[0].NodeID != 1 || resp.Brokers[0].Host == "" || resp.Brokers[0].Port == 0 {
			t.Errorf("version %d: the brokers are %+v", tc.version, resp.Brokers)
		}
	}
}

// Topics are told a page at a time: a page that ends before everything is
// told says where the next starts.
func TestDescribeTopicPartitions(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	for _, name := range []string{"c", "a", "b"} {
		createTopic(ctx, t, c, name, 3)
	}

	describe := func(limit int32, cursor *kmsg.DescribeTopicPartitionsRequestCursor) *kmsg.DescribeTopicPartitionsResponse {
		resp := ask[*kmsg.DescribeTopicPartitionsResponse](ctx, t, c, &kmsg.DescribeTopicPartitionsRequest{ResponsePartitionLimit: limit, Cursor: cursor})
		if resp.ThrottleMillis != 0 {
			t.Errorf("throttled by %d", resp.ThrottleMillis)
		}
		return resp
	}
	// A topic goes on over a page's end: the cursor names where, and the
	// next page takes it up from there.
	var told []string
	var partitions int
	pages := 0
	limit, cursor := int32(4), (*kmsg.DescribeTopicPartitionsRequestCursor)(nil)
	for {
		if pages++; pages > 10 {
			t.Fatal("the pages do not end")
		}
		resp := describe(limit, cursor)
		inPage := 0
		for _, topic := range resp.Topics {
			if topic.ErrorCode != 0 {
				t.Errorf("%s: error %d", *topic.Topic, topic.ErrorCode)
			}
			told = append(told, *topic.Topic)
			inPage += len(topic.Partitions)
			for _, p := range topic.Partitions {
				if p.LeaderID != 1 || !slices.Equal(p.Replicas, []int32{1}) {
					t.Errorf("%s partition %d: %+v", *topic.Topic, p.Partition, p)
				}
			}
		}
		partitions += inPage
		if inPage > 4 {
			t.Errorf("page %d tells %d partitions, over the limit of 4", pages, inPage)
		}
		if resp.NextCursor == nil {
			break
		}
		cursor = &kmsg.DescribeTopicPartitionsRequestCursor{Topic: resp.NextCursor.Topic, Partition: resp.NextCursor.Partition}
	}
	if !slices.Equal(told, []string{"a", "b", "b", "c", "c"}) || partitions != 9 {
		t.Errorf("told %q with %d partitions, want a, b, b, c and c with 9", told, partitions)
	}

	// Topics named come in the order named, with one that is not there
	// refused by name in its place.
	resp := ask[*kmsg.DescribeTopicPartitionsResponse](ctx, t, c, &kmsg.DescribeTopicPartitionsRequest{Topics: []kmsg.DescribeTopicPartitionsRequestTopic{{Topic: "missing"}, {Topic: "c"}, {Topic: "a"}}})
	if len(resp.Topics) != 3 || resp.Topics[0].ErrorCode != 3 || *resp.Topics[1].Topic != "c" || *resp.Topics[2].Topic != "a" || resp.Topics[2].ErrorCode != 0 {
		t.Errorf("the topics are %+v", resp.Topics)
	}
}
