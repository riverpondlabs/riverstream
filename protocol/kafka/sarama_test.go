package kafka_test

import (
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// saramaVersions are the protocol versions the tests speak in: the one
// sarama takes by default, which is what a client of it gets without asking,
// and the newest it knows, which is what it makes of a broker that says it
// speaks the newest.
var saramaVersions = []struct {
	name    string
	version sarama.KafkaVersion
}{
	{"2.8", sarama.DefaultVersion},
	{"4.3", sarama.MaxVersion},
}

// TestMain silences sarama before any of it runs. Its loggers are globals
// that every client reads as it works, and clients of a test before this one
// may still be shutting down while the next one starts.
func TestMain(m *testing.M) {
	sarama.Logger = log.New(io.Discard, "", 0)
	sarama.DebugLogger = log.New(io.Discard, "", 0)
	os.Exit(m.Run())
}

// saramaConfig is sarama's config for the version, saying nothing of what
// it gets up to.
func saramaConfig(t *testing.T, version sarama.KafkaVersion) *sarama.Config {
	t.Helper()
	cfg := sarama.NewConfig()
	cfg.Version = version
	cfg.ClientID = "riverstream-test"
	// What a synchronous producer needs to hand a record's position back.
	cfg.Producer.Return.Successes = true
	return cfg
}

// readMessages takes count messages from a partition consumer, within a
// bound that keeps a partition never delivering from hanging a test.
func readMessages(t *testing.T, pc sarama.PartitionConsumer, count int64) []string {
	t.Helper()
	var out []string
	timeout := time.After(20 * time.Second)
	for int64(len(out)) < count {
		select {
		case msg := <-pc.Messages():
			out = append(out, string(msg.Value))
		case err := <-pc.Errors():
			t.Fatalf("consuming: %v", err)
		case <-timeout:
			t.Fatalf("%d of %d messages came: %q", len(out), count, out)
		}
	}
	return out
}

// Sarama is the reference for compatibility: a client library written with
// no knowledge of this broker, speaking the protocol as Kafka's own clients
// do. A producer's records are in the topic as it says, and a consumer reads
// them back.
func TestSaramaProduceAndConsume(t *testing.T) {
	b := startBroker(t, nil, nil)
	for _, v := range saramaVersions {
		t.Run(v.name, func(t *testing.T) {
			cfg := saramaConfig(t, v.version)
			admin, err := sarama.NewClusterAdmin([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewClusterAdmin: %v", err)
			}
			defer admin.Close()

			topic := "sarama-" + v.name
			if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 3, ReplicationFactor: 1}, false); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			described, err := admin.DescribeTopics([]string{topic})
			if err != nil || len(described) != 1 || described[0].Err != sarama.ErrNoError {
				t.Fatalf("DescribeTopics: %+v, %v", described, err)
			}
			if got := described[0]; got.Name != topic || len(got.Partitions) != 3 {
				t.Errorf("the topic is %+v with %d partitions", got, len(got.Partitions))
			}
			for _, p := range described[0].Partitions {
				if p.Leader != 1 || !slices.Equal(p.Replicas, []int32{1}) || !slices.Equal(p.Isr, []int32{1}) || p.Err != sarama.ErrNoError {
					t.Errorf("partition %d is %+v", p.ID, p)
				}
			}
			brokers, controller, err := admin.DescribeCluster()
			if err != nil || len(brokers) != 1 || brokers[0].ID() != 1 || controller != 1 {
				t.Errorf("the cluster is %v with controller %d, %v", brokers, controller, err)
			}

			producer, err := sarama.NewSyncProducer([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewSyncProducer: %v", err)
			}
			defer producer.Close()
			// Nine records, keyed so that they spread over the partitions.
			var sent []string
			counts := map[int32]int64{}
			for i := range 9 {
				value := fmt.Sprintf("value-%d", i)
				partition, offset, err := producer.SendMessage(&sarama.ProducerMessage{Topic: topic, Key: sarama.StringEncoder(fmt.Sprintf("key-%d", i)), Value: sarama.StringEncoder(value)})
				if err != nil {
					t.Fatalf("SendMessage: %v", err)
				}
				if partition < 0 || partition >= 3 || offset != counts[partition] {
					t.Errorf("the record went to partition %d at offset %d, want the partition's %d", partition, offset, counts[partition])
				}
				counts[partition]++
				sent = append(sent, value)
			}

			consumer, err := sarama.NewConsumer([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewConsumer: %v", err)
			}
			defer consumer.Close()
			topics, err := consumer.Topics()
			if err != nil || !slices.Contains(topics, topic) {
				t.Errorf("the topics are %q, %v", topics, err)
			}
			var got []string
			for p := int32(0); p < 3; p++ {
				pc, err := consumer.ConsumePartition(topic, p, sarama.OffsetOldest)
				if err != nil {
					t.Fatalf("ConsumePartition(%d): %v", p, err)
				}
				if high := pc.HighWaterMarkOffset(); high != counts[p] {
					t.Errorf("partition %d ends at %d, want %d", p, high, counts[p])
				}
				got = append(got, readMessages(t, pc, counts[p])...)
				if err := pc.Close(); err != nil {
					t.Errorf("closing partition %d: %v", p, err)
				}
			}
			slices.Sort(sent)
			slices.Sort(got)
			if !slices.Equal(got, sent) {
				t.Errorf("the consumer read %q, want %q", got, sent)
			}

			// Where the partitions are, by position and by time.
			client, err := sarama.NewClient([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer client.Close()
			for p, want := range counts {
				if newest, err := client.GetOffset(topic, p, sarama.OffsetNewest); err != nil || newest != want {
					t.Errorf("the newest offset of partition %d is %d, %v; want %d", p, newest, err, want)
				}
				if oldest, err := client.GetOffset(topic, p, sarama.OffsetOldest); err != nil || oldest != 0 {
					t.Errorf("the oldest offset of partition %d is %d, %v; want 0", p, oldest, err)
				}
				at, err := client.GetOffset(topic, p, time.Now().Add(-time.Hour).UnixMilli())
				if err != nil || at != 0 {
					t.Errorf("an hour ago partition %d was at %d, %v; want 0", p, at, err)
				}
			}
			// A partition that is not there is refused, not hung up on.
			if _, err := consumer.ConsumePartition("missing", 0, sarama.OffsetOldest); err == nil {
				t.Error("a partition of a missing topic was consumed")
			}
		})
	}
}

// The protocol of Kafka 0.10.2 is spoken as its clients speak it: a
// producer sends message sets, and a consumer of the same version reads
// them back. This is the protocol the clients of the versions before
// batches speak, which the broker answers with what those mean.
func TestSaramaLegacyProtocol(t *testing.T) {
	b := startBroker(t, nil, nil)
	cfg := saramaConfig(t, sarama.V0_10_2_1)

	admin, err := sarama.NewClusterAdmin([]string{b.addr}, cfg)
	if err != nil {
		t.Fatalf("NewClusterAdmin: %v", err)
	}
	defer admin.Close()
	topic := "legacy-sarama"
	if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}

	producer, err := sarama.NewSyncProducer([]string{b.addr}, cfg)
	if err != nil {
		t.Fatalf("NewSyncProducer: %v", err)
	}
	defer producer.Close()
	var sent []string
	for i := range 3 {
		value := fmt.Sprintf("value-%d", i)
		partition, offset, err := producer.SendMessage(&sarama.ProducerMessage{Topic: topic, Key: sarama.StringEncoder("k"), Value: sarama.StringEncoder(value), Timestamp: time.Now()})
		if err != nil || partition != 0 || offset != int64(i) {
			t.Errorf("SendMessage(%d): partition %d, offset %d, %v; want partition 0 at offset %d", i, partition, offset, err, i)
		}
		sent = append(sent, value)
	}

	consumer, err := sarama.NewConsumer([]string{b.addr}, cfg)
	if err != nil {
		t.Fatalf("NewConsumer: %v", err)
	}
	defer consumer.Close()
	pc, err := consumer.ConsumePartition(topic, 0, sarama.OffsetOldest)
	if err != nil {
		t.Fatalf("ConsumePartition: %v", err)
	}
	if got := readMessages(t, pc, 3); !slices.Equal(got, sent) {
		t.Errorf("the consumer read %q, want %q", got, sent)
	}
	if err := pc.Close(); err != nil {
		t.Errorf("closing the partition: %v", err)
	}
}

// The administration of topics works as at Kafka: made, described with
// their config, changed, trimmed, and deleted. What the broker does not
// keep is refused as at Kafka with it switched off.
func TestSaramaAdmin(t *testing.T) {
	b := startBroker(t, nil, nil)
	for _, v := range saramaVersions {
		t.Run(v.name, func(t *testing.T) {
			cfg := saramaConfig(t, v.version)
			admin, err := sarama.NewClusterAdmin([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewClusterAdmin: %v", err)
			}
			defer admin.Close()
			topic := "admin-" + v.name

			if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 2, ReplicationFactor: 1, ConfigEntries: map[string]*string{"retention.ms": ptr("60000")}}, false); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			configOf := func(name string) *sarama.ConfigEntry {
				described, err := admin.DescribeConfigs([]*sarama.ConfigResource{{Type: sarama.TopicResource, Name: topic}}, sarama.DescribeConfigsOptions{})
				if err != nil || len(described) != 1 || described[0].ErrorCode != sarama.ErrNoError {
					t.Fatalf("DescribeConfigs: %+v, %v", described, err)
				}
				for _, entry := range described[0].Configs {
					if entry.Name == name {
						return &entry
					}
				}
				return nil
			}
			if entry := configOf("retention.ms"); entry == nil || entry.Value != "60000" || entry.Default {
				t.Errorf("retention.ms is %+v, want the topic's own", entry)
			}
			// Changed one entry at a time.
			if err := admin.IncrementalAlterConfig(sarama.TopicResource, topic, map[string]sarama.IncrementalAlterConfigsEntry{"retention.ms": {Operation: sarama.IncrementalAlterConfigsOperationSet, Value: ptr("120000")}}, false); err != nil {
				t.Errorf("IncrementalAlterConfig: %v", err)
			}
			if entry := configOf("retention.ms"); entry == nil || entry.Value != "120000" {
				t.Errorf("retention.ms is %+v, want 120000", entry)
			}
			if err := admin.IncrementalAlterConfig(sarama.TopicResource, topic, map[string]sarama.IncrementalAlterConfigsEntry{"retention.ms": {Operation: sarama.IncrementalAlterConfigsOperationDelete}}, false); err != nil {
				t.Errorf("IncrementalAlterConfig: %v", err)
			}
			if entry := configOf("retention.ms"); entry == nil || entry.Value != "604800000" || !entry.Default {
				t.Errorf("retention.ms is %+v, want the default back", entry)
			}
			// What makes no sense is refused.
			if err := admin.CreateTopic("bad name!", &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err == nil {
				t.Error("a topic with a name that cannot be was made")
			}
			if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err == nil {
				t.Error("a topic that is there was made again")
			}

			// Records, where they are, and trimmed. They go to a partition
			// named in the message, which takes sarama's manual partitioner:
			// with any other, the partition named is only a hint.
			pinned := saramaConfig(t, v.version)
			pinned.Producer.Partitioner = sarama.NewManualPartitioner
			producer, err := sarama.NewSyncProducer([]string{b.addr}, pinned)
			if err != nil {
				t.Fatalf("NewSyncProducer: %v", err)
			}
			defer producer.Close()
			for i := range 5 {
				if _, _, err := producer.SendMessage(&sarama.ProducerMessage{Topic: topic, Partition: 1, Value: sarama.StringEncoder(fmt.Sprintf("value-%d", i))}); err != nil {
					t.Fatalf("SendMessage: %v", err)
				}
			}
			// How much each partition holds, as the broker's one directory
			// tells of it: the partition written to holds its records, and
			// the other nothing.
			sizesOf := func() map[int32]int64 {
				t.Helper()
				dirs, err := admin.DescribeLogDirs([]int32{1})
				if err != nil || len(dirs[1]) != 1 {
					t.Fatalf("DescribeLogDirs: %+v, %v", dirs, err)
				}
				dir := dirs[1][0]
				if dir.ErrorCode != sarama.ErrNoError || len(dir.Topics) != 1 || dir.Topics[0].Topic != topic || len(dir.Topics[0].Partitions) != 2 {
					t.Fatalf("DescribeLogDirs: %+v", dir)
				}
				out := map[int32]int64{}
				for _, p := range dir.Topics[0].Partitions {
					if p.OffsetLag != 0 || p.IsTemporary {
						t.Errorf("partition %d lags by %d, temporary %t", p.PartitionID, p.OffsetLag, p.IsTemporary)
					}
					out[p.PartitionID] = p.Size
				}
				return out
			}
			before := sizesOf()
			if before[0] != 0 || before[1] <= 0 {
				t.Errorf("the partitions hold %v bytes, want nothing and something", before)
			}
			positions, err := admin.ListOffsets(map[string]map[int32]int64{topic: {1: sarama.OffsetNewest, 0: sarama.OffsetOldest}}, nil)
			if err != nil || positions[topic][1].Err != sarama.ErrNoError || positions[topic][0].Err != sarama.ErrNoError || positions[topic][1].Offset != 5 || positions[topic][0].Offset != 0 {
				t.Errorf("the positions are %+v and %+v, %v; want 5 and 0", positions[topic][1], positions[topic][0], err)
			}
			if err := admin.DeleteRecords(topic, map[int32]int64{1: 2}); err != nil {
				t.Errorf("DeleteRecords: %v", err)
			}
			if after := sizesOf()[1]; after <= 0 || after >= before[1] {
				t.Errorf("after the trimming the partition holds %d bytes, want less than the %d it held", after, before[1])
			}
			consumer, err := sarama.NewConsumer([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewConsumer: %v", err)
			}
			defer consumer.Close()
			positions, err = admin.ListOffsets(map[string]map[int32]int64{topic: {1: sarama.OffsetOldest}}, nil)
			if err != nil || positions[topic][1].Err != sarama.ErrNoError || positions[topic][1].Offset != 2 {
				t.Errorf("partition 1 starts at %+v, %v; want 2", positions[topic][1], err)
			}
			pc, err := consumer.ConsumePartition(topic, 1, sarama.OffsetOldest)
			if err != nil {
				t.Fatalf("ConsumePartition: %v", err)
			}
			if got := readMessages(t, pc, 3); !slices.Equal(got, []string{"value-2", "value-3", "value-4"}) {
				t.Errorf("what is left is %q", got)
			}
			if err := pc.Close(); err != nil {
				t.Errorf("closing the partition: %v", err)
			}

			// Nothing is reassigned, and no ACL is kept.
			status, err := admin.ListPartitionReassignments(topic, []int32{0})
			if err != nil || len(status[topic]) != 0 {
				t.Errorf("ListPartitionReassignments: %+v, %v; want no partition reassigned", status, err)
			}
			acl := &sarama.ResourceAcls{
				Resource: sarama.Resource{ResourceType: sarama.AclResourceTopic, ResourceName: topic},
				Acls:     []*sarama.Acl{{Host: "*", Operation: sarama.AclOperationRead, PermissionType: sarama.AclPermissionAllow}},
			}
			if err := admin.CreateACLs([]*sarama.ResourceAcls{acl}); err == nil {
				t.Error("an ACL was created")
			}

			// Deleted, and gone.
			if err := admin.DeleteTopic(topic); err != nil {
				t.Errorf("DeleteTopic: %v", err)
			}
			if described, err := admin.DescribeTopics([]string{topic}); err != nil || len(described) != 1 || described[0].Err != sarama.ErrUnknownTopicOrPartition {
				t.Errorf("the deleted topic is %+v, %v; want unknown", described, err)
			}
		})
	}
}

// An idempotent producer of sarama's making is given an id, and its batches
// are numbered by it: the broker checks the numbering as it takes them.
func TestSaramaIdempotentProducer(t *testing.T) {
	b := startBroker(t, nil, nil)
	for _, v := range saramaVersions {
		t.Run(v.name, func(t *testing.T) {
			cfg := saramaConfig(t, v.version)
			cfg.Producer.Idempotent = true
			cfg.Producer.RequiredAcks = sarama.WaitForAll
			cfg.Net.MaxOpenRequests = 1
			admin, err := sarama.NewClusterAdmin([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewClusterAdmin: %v", err)
			}
			defer admin.Close()
			topic := "idempotent-" + v.name
			if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}

			producer, err := sarama.NewSyncProducer([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewSyncProducer: %v", err)
			}
			defer producer.Close()
			var sent []string
			for i := range 5 {
				value := fmt.Sprintf("value-%d", i)
				partition, offset, err := producer.SendMessage(&sarama.ProducerMessage{Topic: topic, Key: sarama.StringEncoder(value), Value: sarama.StringEncoder(value)})
				if err != nil || partition != 0 || offset != int64(i) {
					t.Errorf("SendMessage(%d): partition %d, offset %d, %v; want partition 0 at offset %d", i, partition, offset, err, i)
				}
				sent = append(sent, value)
			}

			consumer, err := sarama.NewConsumer([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewConsumer: %v", err)
			}
			defer consumer.Close()
			pc, err := consumer.ConsumePartition(topic, 0, sarama.OffsetOldest)
			if err != nil {
				t.Fatalf("ConsumePartition: %v", err)
			}
			if got := readMessages(t, pc, 5); !slices.Equal(got, sent) {
				t.Errorf("the consumer read %q, want %q", got, sent)
			}
			if err := pc.Close(); err != nil {
				t.Errorf("closing the partition: %v", err)
			}
		})
	}
}
