package kafka_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// codes are the error codes of the topics of an answer, in order.
func codes(topics []kmsg.CreateTopicsResponseTopic) []int16 {
	out := make([]int16, len(topics))
	for i, t := range topics {
		out[i] = t.ErrorCode
	}
	return out
}

func TestCreateTopics(t *testing.T) {
	b := startBroker(t, nil, func(cfg *engine.Config) { cfg.DefaultPartitions = 4 })
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "taken", 1)
	for _, version := range []int16{0, 7} {
		orders, plain, twice := fmt.Sprintf("orders-%d", version), fmt.Sprintf("plain-%d", version), fmt.Sprintf("twice-%d", version)
		resp := ask[*kmsg.CreateTopicsResponse](ctx, t, c, &kmsg.CreateTopicsRequest{
			Version: version,
			Topics: []kmsg.CreateTopicsRequestTopic{
				// Made with two partitions and a config of its own.
				{Topic: orders, NumPartitions: 2, ReplicationFactor: 1, Configs: []kmsg.CreateTopicsRequestTopicConfig{{Name: "retention.ms", Value: ptr("60000")}}},
				// Made with the default partitions, and replicated once
				// by default: -1 is how a request says "the default", and
				// the cluster has the one broker.
				{Topic: plain, NumPartitions: -1, ReplicationFactor: -1},
				{Topic: "bad name!", NumPartitions: -1, ReplicationFactor: -1},
				{Topic: "none", NumPartitions: 0, ReplicationFactor: -1},
				{Topic: "spread", NumPartitions: -1, ReplicationFactor: 3},
				{Topic: "bogus", NumPartitions: -1, ReplicationFactor: -1, Configs: []kmsg.CreateTopicsRequestTopicConfig{{Name: "cleanup.policy", Value: ptr("bogus")}}},
				{Topic: twice, NumPartitions: -1, ReplicationFactor: -1},
				{Topic: twice, NumPartitions: -1, ReplicationFactor: -1},
				// One that is there already.
				{Topic: "taken", NumPartitions: -1, ReplicationFactor: -1},
			},
		})
		// A refused topic is refused on its own, with what is wrong with
		// it; the rest are made.
		want := []int16{0, 0, 17, 37, 38, 40, 0, 42, 36}
		if got := codes(resp.Topics); !slices.Equal(got, want) {
			t.Fatalf("version %d: errors %v, want %v", version, got, want)
		}
		// A version says what it has to say it with: what a topic came
		// out with from version 1, an id from 5.
		for i, want := range want {
			topic := resp.Topics[i]
			if version == 0 {
				continue
			}
			if (topic.ErrorMessage != nil) != (want != 0) || (want != 0 && *topic.ErrorMessage == "") {
				t.Errorf("version %d, %s: error %d with message %v", version, topic.Topic, want, topic.ErrorMessage)
			}
		}
		made, byDefault := resp.Topics[0], resp.Topics[1]
		if version >= 1 && (made.NumPartitions != 2 || made.ReplicationFactor != 1 || byDefault.NumPartitions != 4) {
			t.Errorf("version %d: %+v and %+v", version, made, byDefault)
		}
		if version >= 5 && made.TopicID == ([16]byte{}) {
			t.Errorf("version %d: a made topic has no id: %+v", version, made)
		}

		// The metadata tells of them as they were made.
		meta := metadataOf(ctx, t, c, 1, orders, plain)
		if meta.Topics[0].ErrorCode != 0 || len(meta.Topics[0].Partitions) != 2 || meta.Topics[1].ErrorCode != 0 || len(meta.Topics[1].Partitions) != 4 {
			t.Errorf("version %d: the metadata tells %+v", version, meta.Topics)
		}
	}

	// ValidateOnly asks whether the topics could be made, and makes none.
	resp := ask[*kmsg.CreateTopicsResponse](ctx, t, c, &kmsg.CreateTopicsRequest{
		Version:      7,
		ValidateOnly: true,
		Topics:       []kmsg.CreateTopicsRequestTopic{{Topic: "maybe", NumPartitions: -1, ReplicationFactor: -1}, {Topic: "none", NumPartitions: -5, ReplicationFactor: -1}},
	})
	if got := codes(resp.Topics); !slices.Equal(got, []int16{0, 37}) {
		t.Errorf("errors %v, want 0 and 37", got)
	}
	if meta := metadataOf(ctx, t, c, 1, "maybe"); meta.Topics[0].ErrorCode != 3 {
		t.Errorf("a topic was made on a ValidateOnly request: %+v", meta.Topics[0])
	}
}

func TestDeleteTopics(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	for _, name := range []string{"a", "b", "c", "d"} {
		createTopic(ctx, t, c, name, 1)
	}

	// Up to version 5 a request names topics by name.
	resp := ask[*kmsg.DeleteTopicsResponse](ctx, t, c, &kmsg.DeleteTopicsRequest{Version: 0, TopicNames: []string{"a", "missing"}})
	if len(resp.Topics) != 2 || resp.Topics[0].ErrorCode != 0 || resp.Topics[1].ErrorCode != 3 || *resp.Topics[1].Topic != "missing" {
		t.Errorf("version 0: %+v", resp.Topics)
	}

	// From version 6 by name or by id, and an id the broker does not know
	// is refused as one.
	id := metadataOf(ctx, t, c, 12, "c").Topics[0].TopicID
	resp = ask[*kmsg.DeleteTopicsResponse](ctx, t, c, &kmsg.DeleteTopicsRequest{Version: 6, Topics: []kmsg.DeleteTopicsRequestTopic{
		{Topic: ptr("b")},
		{TopicID: id},
		{TopicID: [16]byte{9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9, 9}},
	}})
	if len(resp.Topics) != 3 {
		t.Fatalf("version 6: %+v", resp.Topics)
	}
	if resp.Topics[0].ErrorCode != 0 || resp.Topics[1].ErrorCode != 0 || resp.Topics[2].ErrorCode != 100 {
		t.Errorf("version 6: errors %d, %d, %d; want 0, 0 and 100", resp.Topics[0].ErrorCode, resp.Topics[1].ErrorCode, resp.Topics[2].ErrorCode)
	}
	// What was deleted is gone, by its name as by its id, and what was
	// not is there still.
	if resp.Topics[1].Topic == nil || *resp.Topics[1].Topic != "c" {
		t.Errorf("a topic deleted by its id is answered as %v", resp.Topics[1].Topic)
	}
	if meta := metadataOf(ctx, t, c, 6, "a", "b", "c", "d"); len(meta.Topics) != 4 || meta.Topics[0].ErrorCode != 3 || meta.Topics[1].ErrorCode != 3 || meta.Topics[2].ErrorCode != 3 || meta.Topics[3].ErrorCode != 0 {
		t.Errorf("the metadata tells %+v", meta.Topics)
	}
}

// configsOf describes a resource's configs at the version, by name.
func configsOf(ctx context.Context, t *testing.T, c *kafkaclient.Client, version int16, kind kmsg.ConfigResourceType, name string) map[string]kmsg.DescribeConfigsResponseResourceConfig {
	t.Helper()
	resp := ask[*kmsg.DescribeConfigsResponse](ctx, t, c, &kmsg.DescribeConfigsRequest{
		Version:   version,
		Resources: []kmsg.DescribeConfigsRequestResource{{ResourceType: kind, ResourceName: name}},
	})
	out := map[string]kmsg.DescribeConfigsResponseResourceConfig{}
	for _, entry := range resp.Resources[0].Configs {
		out[entry.Name] = entry
	}
	return out
}

// A topic's config is described with what the topic sets and what the
// defaults are, and changed one entry at a time.
func TestTopicConfigs(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)
	const topic = kmsg.ConfigResourceTypeTopic
	set := func(name, value string) kmsg.IncrementalAlterConfigsRequestResourceConfig {
		return kmsg.IncrementalAlterConfigsRequestResourceConfig{Name: name, Op: kmsg.IncrementalAlterConfigOpSet, Value: ptr(value)}
	}

	// What cannot be done is refused per resource, with what is wrong.
	resp := ask[*kmsg.IncrementalAlterConfigsResponse](ctx, t, c, &kmsg.IncrementalAlterConfigsRequest{Resources: []kmsg.IncrementalAlterConfigsRequestResource{
		{ResourceType: topic, ResourceName: "orders", Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{set("retention.ms", "3600000")}},
		{ResourceType: topic, ResourceName: "missing", Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{set("retention.ms", "1")}},
		{ResourceType: topic, ResourceName: "orders", Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{set("no.such.config", "1")}},
		{ResourceType: topic, ResourceName: "orders", Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{{Name: "retention.ms", Op: kmsg.IncrementalAlterConfigOpSet}}},
		{ResourceType: topic, ResourceName: "orders", Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{set("retention.ms", "not-a-number")}},
		{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: "1", Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{set("num.partitions", "9")}},
	}})
	var got []int16
	for _, res := range resp.Resources {
		got = append(got, res.ErrorCode)
		if res.ErrorCode != 0 && (res.ErrorMessage == nil || *res.ErrorMessage == "") {
			t.Errorf("%s: error %d says nothing", res.ResourceName, res.ErrorCode)
		}
	}
	// A config the broker does not know of a topic is refused, a value
	// not given is a bad request, as is changing the broker's own settings.
	if want := []int16{0, 3, 40, 42, 40, 42}; !slices.Equal(got, want) {
		t.Fatalf("errors %v, want %v", got, want)
	}

	// Version 0 says which are defaults; after it, where each comes from.
	for _, version := range []int16{0, 4} {
		configs := configsOf(ctx, t, c, version, topic, "orders")
		retention, cleanup := configs["retention.ms"], configs["cleanup.policy"]
		if retention.Value == nil || *retention.Value != "3600000" || cleanup.Value == nil || *cleanup.Value != "delete" {
			t.Errorf("version %d: retention.ms is %v and cleanup.policy is %v", version, retention.Value, cleanup.Value)
		}
		if version == 0 {
			if retention.IsDefault || !cleanup.IsDefault {
				t.Errorf("version 0: retention.ms %+v and cleanup.policy %+v, want set and default", retention, cleanup)
			}
			continue
		}
		if retention.Source != kmsg.ConfigSourceDynamicTopicConfig || cleanup.Source != kmsg.ConfigSourceDefaultConfig {
			t.Errorf("version %d: retention.ms comes from %d and cleanup.policy from %d, want the topic and the default", version, retention.Source, cleanup.Source)
		}
		if configs["max.message.bytes"].Value == nil || configs["compression.type"].Value == nil {
			t.Errorf("version %d: a topic config is missing", version)
		}
	}

	// Deleting an entry puts the default back.
	resp = ask[*kmsg.IncrementalAlterConfigsResponse](ctx, t, c, &kmsg.IncrementalAlterConfigsRequest{Resources: []kmsg.IncrementalAlterConfigsRequestResource{
		{ResourceType: topic, ResourceName: "orders", Configs: []kmsg.IncrementalAlterConfigsRequestResourceConfig{{Name: "retention.ms", Op: kmsg.IncrementalAlterConfigOpDelete}}},
	}})
	if resp.Resources[0].ErrorCode != 0 {
		t.Fatalf("delete retention.ms: error %d", resp.Resources[0].ErrorCode)
	}
	if retention := configsOf(ctx, t, c, 4, topic, "orders")["retention.ms"]; retention.Value == nil || *retention.Value != "604800000" || retention.Source != kmsg.ConfigSourceDefaultConfig {
		t.Errorf("retention.ms is %+v, want the default back", retention)
	}

	// The broker's own settings are described for the broker there is.
	broker := configsOf(ctx, t, c, 4, kmsg.ConfigResourceTypeBroker, "1")
	if broker["num.partitions"].Value == nil || broker["group.max.session.timeout.ms"].Value == nil {
		t.Errorf("the broker's configs are missing: %+v", broker)
	}
	if resp := ask[*kmsg.DescribeConfigsResponse](ctx, t, c, &kmsg.DescribeConfigsRequest{Resources: []kmsg.DescribeConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeBroker, ResourceName: "2"}}}); resp.Resources[0].ErrorCode != 42 {
		t.Errorf("a broker that is not there: error %d, want 42", resp.Resources[0].ErrorCode)
	}
	if resp := ask[*kmsg.DescribeConfigsResponse](ctx, t, c, &kmsg.DescribeConfigsRequest{Resources: []kmsg.DescribeConfigsRequestResource{{ResourceType: topic, ResourceName: "missing"}}}); resp.Resources[0].ErrorCode != 3 {
		t.Errorf("a topic that is not there: error %d, want 3", resp.Resources[0].ErrorCode)
	}
}

// The engine's own retention stands under the topic's retention.ms and the
// broker's log.retention.ms, and a negative one, which keeps records for
// good, is said as Kafka says it: -1.
func TestConfigsDescribeTheEngineRetention(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		retention time.Duration
		want      string
	}{
		{time.Hour, "3600000"},
		{-time.Second, "-1"},
	} {
		b := startBroker(t, nil, func(cfg *engine.Config) { cfg.Retention = tc.retention })
		c := dial(t, b)
		createTopic(ctx, t, c, "orders", 1)

		retention := configsOf(ctx, t, c, 4, kmsg.ConfigResourceTypeTopic, "orders")["retention.ms"]
		if retention.Value == nil || *retention.Value != tc.want || retention.Source != kmsg.ConfigSourceDefaultConfig {
			t.Errorf("retention of %s: retention.ms is %+v, want the default %s", tc.retention, retention, tc.want)
		}
		log := configsOf(ctx, t, c, 4, kmsg.ConfigResourceTypeBroker, "1")["log.retention.ms"]
		if log.Value == nil || *log.Value != tc.want {
			t.Errorf("retention of %s: log.retention.ms is %v, want %s", tc.retention, log.Value, tc.want)
		}
	}
}

// The engine's timestamp type, skew and lag stand under the topic's
// message.timestamp.type, message.timestamp.after.max.ms and
// message.timestamp.before.max.ms and under the broker's
// log.message.timestamp.type, log.message.timestamp.after.max.ms and
// log.message.timestamp.before.max.ms, and no skew or lag is said as Kafka
// says no limit.
func TestConfigsDescribeTheTimestampSettings(t *testing.T) {
	ctx := context.Background()
	const none = "9223372036854775807"
	for _, tc := range []struct {
		typ      record.TimestampType
		skew     time.Duration
		lag      time.Duration
		wantType string
		wantSkew string
		wantLag  string
	}{
		{record.CreateTime, 0, 0, "CreateTime", none, none},
		{record.LogAppendTime, time.Hour, 0, "LogAppendTime", "3600000", none},
		{record.CreateTime, 0, time.Minute, "CreateTime", none, "60000"},
		{record.CreateTime, -time.Second, -time.Second, "CreateTime", none, none},
	} {
		b := startBroker(t, nil, func(cfg *engine.Config) {
			cfg.TimestampType, cfg.MaxTimestampSkew, cfg.MaxTimestampLag = tc.typ, tc.skew, tc.lag
		})
		c := dial(t, b)
		createTopic(ctx, t, c, "orders", 1)

		topic := configsOf(ctx, t, c, 4, kmsg.ConfigResourceTypeTopic, "orders")
		if kind := topic["message.timestamp.type"]; kind.Value == nil || *kind.Value != tc.wantType || kind.Source != kmsg.ConfigSourceDefaultConfig {
			t.Errorf("a %v broker: message.timestamp.type is %+v, want the default %s", tc.typ, kind, tc.wantType)
		}
		if skew := topic["message.timestamp.after.max.ms"]; skew.Value == nil || *skew.Value != tc.wantSkew || skew.Source != kmsg.ConfigSourceDefaultConfig {
			t.Errorf("a broker of skew %s: message.timestamp.after.max.ms is %+v, want the default %s", tc.skew, skew, tc.wantSkew)
		}
		if lag := topic["message.timestamp.before.max.ms"]; lag.Value == nil || *lag.Value != tc.wantLag || lag.Source != kmsg.ConfigSourceDefaultConfig {
			t.Errorf("a broker of lag %s: message.timestamp.before.max.ms is %+v, want the default %s", tc.lag, lag, tc.wantLag)
		}
		broker := configsOf(ctx, t, c, 4, kmsg.ConfigResourceTypeBroker, "1")
		if log := broker["log.message.timestamp.type"]; log.Value == nil || *log.Value != tc.wantType {
			t.Errorf("a %v broker: log.message.timestamp.type is %v, want %s", tc.typ, log.Value, tc.wantType)
		}
		if log := broker["log.message.timestamp.after.max.ms"]; log.Value == nil || *log.Value != tc.wantSkew {
			t.Errorf("a broker of skew %s: log.message.timestamp.after.max.ms is %v, want %s", tc.skew, log.Value, tc.wantSkew)
		}
		if log := broker["log.message.timestamp.before.max.ms"]; log.Value == nil || *log.Value != tc.wantLag {
			t.Errorf("a broker of lag %s: log.message.timestamp.before.max.ms is %v, want %s", tc.lag, log.Value, tc.wantLag)
		}
	}
}
