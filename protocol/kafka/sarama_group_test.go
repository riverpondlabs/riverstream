package kafka_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// collector is a consumer group handler that hands every record it is given
// to the test, and marks it consumed.
type collector struct {
	got chan<- string

	mu       sync.Mutex
	received []string
}

func (c *collector) Setup(sarama.ConsumerGroupSession) error   { return nil }
func (c *collector) Cleanup(sarama.ConsumerGroupSession) error { return nil }

func (c *collector) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		c.mu.Lock()
		c.received = append(c.received, string(msg.Value))
		c.mu.Unlock()
		c.got <- string(msg.Value)
		session.MarkMessage(msg, "")
	}
	return nil
}

// count is how many records the member has been given so far.
func (c *collector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.received)
}

// consume has a member read the topic until the context ends, as a member
// does: a session that ends, by a rebalance, is followed by another.
func consume(ctx context.Context, member sarama.ConsumerGroup, topic string, handler *collector) {
	go func() {
		for {
			if err := member.Consume(ctx, []string{topic}, handler); err != nil {
				return
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()
}

// take reads the records wanted from the channel, within a bound, and fails
// unless exactly those come: every one of them, and none other.
func take(t *testing.T, got <-chan string, want []string) {
	t.Helper()
	seen := make(map[string]bool, len(want))
	timeout := time.After(30 * time.Second)
	for len(seen) < len(want) {
		select {
		case value := <-got:
			if !slices.Contains(want, value) {
				t.Errorf("%q was read, which was not sent", value)
			}
			seen[value] = true
		case <-timeout:
			t.Fatalf("%d of %d records came: %v", len(seen), len(want), seen)
		}
	}
}

// waitFor polls until what is wanted holds of the group, within a bound,
// and returns the last description.
func waitFor(t *testing.T, admin sarama.ClusterAdmin, group string, want func(*sarama.GroupDescription) bool) *sarama.GroupDescription {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		described, err := admin.DescribeConsumerGroups([]string{group})
		if err == nil && len(described) == 1 && want(described[0]) {
			return described[0]
		}
		if time.Now().After(deadline) {
			t.Fatalf("the group never came to be as wanted: %+v, %v", described, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// committedPositions is the sum of the group's committed positions over a
// topic's partitions.
func committedPositions(t *testing.T, admin sarama.ClusterAdmin, group, topic string) int64 {
	t.Helper()
	positions, err := admin.ListConsumerGroupOffsets(group, nil)
	if err != nil {
		t.Fatalf("ListConsumerGroupOffsets: %v", err)
	}
	var sum int64
	for _, blocks := range positions.Blocks {
		sum += blockOffsets(blocks)
	}
	for _, g := range positions.Groups {
		sum += blockOffsets(g.Blocks[topic])
	}
	return sum
}

func blockOffsets(blocks map[int32]*sarama.OffsetFetchResponseBlock) int64 {
	var sum int64
	for _, block := range blocks {
		sum += max(block.Offset, 0)
	}
	return sum
}

// A consumer group of sarama's making shares a topic's partitions, and keeps
// its place: a member that joins has the partitions dealt again, and what
// was read is committed.
func TestSaramaConsumerGroup(t *testing.T) {
	b := groupBroker(t)
	for _, v := range saramaVersions {
		t.Run(v.name, func(t *testing.T) {
			cfg := saramaConfig(t, v.version)
			cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
			// The versions each try an assignor of their own.
			if v.version == sarama.DefaultVersion {
				cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategyRange()}
			} else {
				cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{sarama.NewBalanceStrategySticky()}
			}
			admin, err := sarama.NewClusterAdmin([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewClusterAdmin: %v", err)
			}
			defer admin.Close()
			topic, group := "shared-"+v.name, "workers-"+v.name
			if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 4, ReplicationFactor: 1}, false); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			producer, err := sarama.NewSyncProducer([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewSyncProducer: %v", err)
			}
			defer producer.Close()
			produce := func(prefix string, n int) []string {
				var sent []string
				for i := range n {
					value := fmt.Sprintf("%s-%d", prefix, i)
					if _, _, err := producer.SendMessage(&sarama.ProducerMessage{Topic: topic, Key: sarama.StringEncoder(value), Value: sarama.StringEncoder(value)}); err != nil {
						t.Fatalf("SendMessage: %v", err)
					}
					sent = append(sent, value)
				}
				return sent
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			// What the members read comes on one channel: whoever is given
			// a record hands it over.
			all := make(chan string, 100)

			// One member reads the lot.
			sent := produce("first", 12)
			one := &collector{got: all}
			member, err := sarama.NewConsumerGroup([]string{b.addr}, group, cfg)
			if err != nil {
				t.Fatalf("NewConsumerGroup: %v", err)
			}
			consume(ctx, member, topic, one)
			take(t, all, sent)
			// The group is settled with its member, under its assignor.
			described := waitFor(t, admin, group, func(d *sarama.GroupDescription) bool {
				return d.Err == sarama.ErrNoError && d.State == "Stable" && len(d.Members) == 1
			})
			if want := map[string]string{"2.8": "range", "4.3": "sticky"}[v.name]; described.Protocol != want {
				t.Errorf("the group runs %q, want %q", described.Protocol, want)
			}
			groups, err := admin.ListConsumerGroups()
			if err != nil {
				t.Errorf("ListConsumerGroups: %v", err)
			}
			if _, listed := groups[group]; !listed {
				t.Errorf("the groups are %v, want %q among them", groups, group)
			}

			// A second member joins: the partitions are dealt again, and
			// what comes after is read by either, each record by one.
			two := &collector{got: all}
			other, err := sarama.NewConsumerGroup([]string{b.addr}, group, cfg)
			if err != nil {
				t.Fatalf("NewConsumerGroup: %v", err)
			}
			consume(ctx, other, topic, two)
			waitFor(t, admin, group, func(d *sarama.GroupDescription) bool {
				return d.Err == sarama.ErrNoError && d.State == "Stable" && len(d.Members) == 2
			})
			take(t, all, produce("second", 12))
			// Both had a share of what came after the second joined.
			if one.count() <= len(sent) || two.count() == 0 {
				t.Errorf("the members have read %d and %d records; want the second to have some and the first more than the %d it read alone", one.count(), two.count(), len(sent))
			}

			// What was read is committed, as far as each partition was
			// read: the commits go in every second or so.
			deadline := time.Now().Add(30 * time.Second)
			for committedPositions(t, admin, group, topic) != 24 {
				if time.Now().After(deadline) {
					t.Fatalf("the committed positions sum to %d, want 24", committedPositions(t, admin, group, topic))
				}
				time.Sleep(100 * time.Millisecond)
			}

			// The members leave, and an empty group can be deleted.
			cancel()
			if err := member.Close(); err != nil {
				t.Errorf("closing the first member: %v", err)
			}
			if err := other.Close(); err != nil {
				t.Errorf("closing the second member: %v", err)
			}
			waitFor(t, admin, group, func(d *sarama.GroupDescription) bool {
				return d.State == "Empty"
			})
			if err := admin.DeleteConsumerGroup(group); err != nil {
				t.Errorf("DeleteConsumerGroup: %v", err)
			}
			if described := waitFor(t, admin, group, func(d *sarama.GroupDescription) bool { return d.State == "Dead" }); described.Err != sarama.ErrNoError {
				t.Errorf("the deleted group is %+v", described)
			}
		})
	}
}
