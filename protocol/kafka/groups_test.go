package kafka_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// groupBroker starts a broker whose groups settle fast, so that a test does
// not wait out Kafka's initial rebalance delay.
func groupBroker(t *testing.T) *testBroker {
	t.Helper()
	return startBroker(t, nil, func(cfg *engine.Config) { cfg.Coordinator.InitialRebalanceDelay = 20 * time.Millisecond })
}

// joinRequest is a member's request to join a group: a consumer speaking the
// "range" protocol, with a subscription for metadata.
func joinRequest(version int16, group, memberID, metadata string) *kmsg.JoinGroupRequest {
	return &kmsg.JoinGroupRequest{
		Version:                version,
		Group:                  group,
		SessionTimeoutMillis:   10000,
		RebalanceTimeoutMillis: 10000,
		MemberID:               memberID,
		ProtocolType:           "consumer",
		Protocols:              []kmsg.JoinGroupRequestProtocol{{Name: "range", Metadata: []byte(metadata)}},
	}
}

// join has a member join a group at the version. It returns once the group
// has gathered, or at once with MEMBER_ID_REQUIRED for a member new to the
// broker.
func join(ctx context.Context, t *testing.T, c *kafkaclient.Client, version int16, group, memberID, metadata string) *kmsg.JoinGroupResponse {
	t.Helper()
	return ask[*kmsg.JoinGroupResponse](ctx, t, c, joinRequest(version, group, memberID, metadata))
}

// syncRequest is a member syncing in a generation, as a leader with the
// assignments for every member or as another member with none.
func syncRequest(version int16, group, memberID string, generation int32, assignments ...kmsg.SyncGroupRequestGroupAssignment) *kmsg.SyncGroupRequest {
	return &kmsg.SyncGroupRequest{Version: version, Group: group, MemberID: memberID, Generation: generation, GroupAssignment: assignments}
}

// heartbeat has a member say it is still in its group.
func heartbeat(ctx context.Context, t *testing.T, c *kafkaclient.Client, group, memberID string, generation int32) *kmsg.HeartbeatResponse {
	t.Helper()
	return ask[*kmsg.HeartbeatResponse](ctx, t, c, &kmsg.HeartbeatRequest{Version: 4, Group: group, MemberID: memberID, Generation: generation})
}

// committed asks a group's positions in a topic's partitions at the version,
// which says whether a request names one group or many. With no partition
// named it asks for every position the group has in the topic. The positions
// come back in the order the partitions were named.
func committed(ctx context.Context, t *testing.T, c *kafkaclient.Client, version int16, group, topic string, partitions ...int32) []kmsg.OffsetFetchResponseTopicPartition {
	t.Helper()
	req := &kmsg.OffsetFetchRequest{Version: version, Group: group}
	if version >= 8 {
		req.Groups = []kmsg.OffsetFetchRequestGroup{{Group: group, Topics: []kmsg.OffsetFetchRequestGroupTopic{{Topic: topic, Partitions: partitions}}}}
	} else {
		req.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: partitions}}
	}
	resp := ask[*kmsg.OffsetFetchResponse](ctx, t, c, req)
	var answer []kmsg.OffsetFetchResponseTopicPartition
	if version >= 8 {
		if len(resp.Groups) != 1 || resp.Groups[0].ErrorCode != 0 || resp.Groups[0].Group != group {
			t.Fatalf("OffsetFetch version %d: %+v", version, resp.Groups)
		}
		for _, entry := range resp.Groups[0].Topics {
			if entry.Topic == topic {
				// The many-groups form has a type of its own for
				// what is the same position.
				for _, p := range entry.Partitions {
					answer = append(answer, kmsg.OffsetFetchResponseTopicPartition{Partition: p.Partition, Offset: p.Offset, LeaderEpoch: p.LeaderEpoch, Metadata: p.Metadata, ErrorCode: p.ErrorCode})
				}
			}
		}
	} else {
		if resp.ErrorCode != 0 {
			t.Fatalf("OffsetFetch version %d: error %d", version, resp.ErrorCode)
		}
		for _, entry := range resp.Topics {
			if entry.Topic == topic {
				answer = entry.Partitions
			}
		}
	}
	if len(partitions) > 0 && len(answer) != len(partitions) {
		t.Fatalf("OffsetFetch version %d: the positions are %+v, want %v", version, answer, partitions)
	}
	for i, p := range answer {
		if len(partitions) > 0 && p.Partition != partitions[i] {
			t.Errorf("OffsetFetch version %d: a position for partition %d came at %d", version, p.Partition, i)
		}
		if p.ErrorCode != 0 {
			t.Errorf("OffsetFetch version %d: partition %d has error %d", version, p.Partition, p.ErrorCode)
		}
	}
	return answer
}

// wantPosition fails unless the position is the offset with the note.
func wantPosition(t *testing.T, what string, got kmsg.OffsetFetchResponseTopicPartition, offset int64, note string) {
	t.Helper()
	if got.Offset != offset || got.Metadata == nil || *got.Metadata != note {
		t.Errorf("%s: offset %d with note %v, want %d with %q", what, got.Offset, got.Metadata, offset, note)
	}
}

// A consumer group is joined by a member that leads the first generation,
// commits positions, and keeps its place with heartbeats.
func TestConsumerGroupJoins(t *testing.T) {
	b := groupBroker(t)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 4)

	// Where a group is coordinated is the one broker, at the address the
	// client reached it at. A transaction has no coordinator here.
	coordinator := ask[*kmsg.FindCoordinatorResponse](ctx, t, c, &kmsg.FindCoordinatorRequest{Version: 1, CoordinatorKey: "workers", CoordinatorType: 0})
	if coordinator.ErrorCode != 0 || coordinator.NodeID != 1 || coordinator.Host == "" || coordinator.Port == 0 {
		t.Errorf("FindCoordinator: %+v", coordinator)
	}
	if txn := ask[*kmsg.FindCoordinatorResponse](ctx, t, c, &kmsg.FindCoordinatorRequest{Version: 1, CoordinatorKey: "tx", CoordinatorType: 1}); txn.ErrorCode != 15 {
		t.Errorf("a transaction coordinator: error %d, want 15", txn.ErrorCode)
	}

	// A member new to the broker is given an id and told to come back with
	// it, from version 4 of the protocol: that gives a member that restarts
	// time to be back before the group settles. Before version 4 a member
	// is taken in at once.
	for _, version := range []int16{0, 4, 9} {
		first := join(ctx, t, c, version, fmt.Sprintf("fresh-%d", version), "", "first")
		switch {
		case version < 4:
			if first.ErrorCode != 0 || first.Generation != 1 || first.LeaderID != first.MemberID || first.MemberID == "" || len(first.Members) != 1 {
				t.Errorf("version %d: a new member got %+v, want to lead a first generation of one", version, first)
			}
		case first.ErrorCode != 79 || first.MemberID == "" || first.Generation != -1 || len(first.Members) != 0:
			t.Errorf("version %d: a new member got %+v, want an id and MEMBER_ID_REQUIRED", version, first)
		}
	}

	// The first member leads the first generation, with its subscription
	// alone to assign.
	member := join(ctx, t, c, 9, "workers", "", "one").MemberID
	joined := join(ctx, t, c, 9, "workers", member, "one")
	if joined.ErrorCode != 0 || joined.Generation != 1 || joined.MemberID != member || joined.LeaderID != member {
		t.Errorf("joining with the id given: %+v", joined)
	}
	if joined.Protocol == nil || *joined.Protocol != "range" || joined.ProtocolType == nil || *joined.ProtocolType != "consumer" {
		t.Errorf("the generation runs %+v and %+v, want consumer and range", joined.ProtocolType, joined.Protocol)
	}
	if len(joined.Members) != 1 || joined.Members[0].MemberID != member || string(joined.Members[0].ProtocolMetadata) != "one" {
		t.Errorf("the members are %+v, want the one with its subscription", joined.Members)
	}

	// It hands in its assignments and gets its own back.
	synced := ask[*kmsg.SyncGroupResponse](ctx, t, c, syncRequest(5, "workers", member, 1, kmsg.SyncGroupRequestGroupAssignment{MemberID: member, MemberAssignment: []byte("all")}))
	if synced.ErrorCode != 0 || string(synced.MemberAssignment) != "all" || synced.Protocol == nil || *synced.Protocol != "range" {
		t.Errorf("syncing: %+v", synced)
	}
	if hb := heartbeat(ctx, t, c, "workers", member, 1); hb.ErrorCode != 0 {
		t.Errorf("a heartbeat: error %d", hb.ErrorCode)
	}

	// It commits positions, each stored or refused on its own.
	resp := ask[*kmsg.OffsetCommitResponse](ctx, t, c, &kmsg.OffsetCommitRequest{
		Version: 9, Group: "workers", Generation: 1, MemberID: member,
		Topics: []kmsg.OffsetCommitRequestTopic{{Topic: "orders", Partitions: []kmsg.OffsetCommitRequestTopicPartition{
			{Partition: 0, Offset: 5, Metadata: ptr("at five")},
			{Partition: 1, Offset: 7},
			{Partition: 9, Offset: 1},
		}}},
	})
	var got []int16
	for _, p := range resp.Topics[0].Partitions {
		got = append(got, p.ErrorCode)
	}
	if !slices.Equal(got, []int16{0, 0, 3}) {
		t.Errorf("committing: errors %v, want 0, 0 and 3", got)
	}

	// They read back at every version, with what was never committed at -1
	// and an empty note where there is none.
	for _, version := range []int16{1, 7, 9} {
		positions := committed(ctx, t, c, version, "workers", "orders", 1, 0, 2)
		if len(positions) != 3 {
			continue
		}
		wantPosition(t, fmt.Sprintf("version %d, partition 1", version), positions[0], 7, "")
		wantPosition(t, fmt.Sprintf("version %d, partition 0", version), positions[1], 5, "at five")
		wantPosition(t, fmt.Sprintf("version %d, partition 2", version), positions[2], -1, "")
	}
	// What there is of the group, with no partition named.
	if positions := committed(ctx, t, c, 9, "workers", "orders"); len(positions) != 2 || positions[0].Partition != 0 || positions[1].Partition != 1 {
		t.Errorf("the group's positions are %+v, want partitions 0 and 1", positions)
	}
	// A group that never committed has none, and that is no error.
	if positions := committed(ctx, t, c, 9, "nobody", "orders", 0); len(positions) != 1 {
		t.Errorf("a group that never committed has %+v", positions)
	} else {
		wantPosition(t, "a group that never committed", positions[0], -1, "")
	}

	// The group is described with its member as it stands. One that does
	// not exist is Dead, which is an answer and not an error.
	for _, version := range []int16{0, 6} {
		resp := ask[*kmsg.DescribeGroupsResponse](ctx, t, c, &kmsg.DescribeGroupsRequest{Version: version, Groups: []string{"workers", "nobody"}})
		workers, nobody := resp.Groups[0], resp.Groups[1]
		if workers.ErrorCode != 0 || workers.Group != "workers" || workers.State != "Stable" || workers.ProtocolType != "consumer" || workers.Protocol != "range" || len(workers.Members) != 1 {
			t.Errorf("version %d: the group is %+v", version, workers)
			continue
		}
		if m := workers.Members[0]; m.MemberID != member || m.ClientID != "riverstream" || m.ClientHost == "" || string(m.ProtocolMetadata) != "one" || string(m.MemberAssignment) != "all" {
			t.Errorf("version %d: the member is %+v", version, m)
		}
		if nobody.ErrorCode != 0 || nobody.State != "Dead" || len(nobody.Members) != 0 {
			t.Errorf("version %d: a group that does not exist is %+v, want Dead", version, nobody)
		}
	}

	// It is listed with the others, by the state asked for.
	for _, version := range []int16{0, 4} {
		resp := ask[*kmsg.ListGroupsResponse](ctx, t, c, &kmsg.ListGroupsRequest{Version: version})
		if resp.ErrorCode != 0 || len(resp.Groups) != 4 {
			t.Errorf("version %d: the groups are %+v", version, resp.Groups)
			continue
		}
		for _, g := range resp.Groups {
			if g.Group == "workers" && (g.ProtocolType != "consumer" || (version >= 4 && g.GroupState != "Stable")) {
				t.Errorf("version %d: the group is listed as %+v", version, g)
			}
		}
	}
	if resp := ask[*kmsg.ListGroupsResponse](ctx, t, c, &kmsg.ListGroupsRequest{Version: 4, StatesFilter: []string{"Stable"}}); len(resp.Groups) != 1 || resp.Groups[0].Group != "workers" {
		t.Errorf("the stable groups are %+v, want workers alone", resp.Groups)
	}
	if resp := ask[*kmsg.ListGroupsResponse](ctx, t, c, &kmsg.ListGroupsRequest{Version: 4, StatesFilter: []string{"Empty"}}); len(resp.Groups) != 0 {
		t.Errorf("the empty groups are %+v, want none", resp.Groups)
	}

	// A group with a member in it is not deleted.
	if resp := ask[*kmsg.DeleteGroupsResponse](ctx, t, c, &kmsg.DeleteGroupsRequest{Version: 2, Groups: []string{"workers", "nobody"}}); len(resp.Groups) != 2 || resp.Groups[0].ErrorCode != 68 || resp.Groups[1].ErrorCode != 69 {
		t.Errorf("deleting: %+v", resp.Groups)
	}

	// What tells a member where it stands.
	steps := []struct {
		name string
		got  int16
		want int16
	}{
		{"a heartbeat from a member not of the group", heartbeat(ctx, t, c, "workers", "ghost", 1).ErrorCode, 25},
		{"a heartbeat to a group that is not there", heartbeat(ctx, t, c, "nobody", member, 1).ErrorCode, 25},
		{"a heartbeat in another generation", heartbeat(ctx, t, c, "workers", member, 9).ErrorCode, 22},
		{"joining with an id the group never gave", join(ctx, t, c, 9, "workers", "ghost", "x").ErrorCode, 25},
		{"syncing in another generation", ask[*kmsg.SyncGroupResponse](ctx, t, c, syncRequest(5, "workers", member, 9)).ErrorCode, 22},
		{"syncing to a group that is not there", ask[*kmsg.SyncGroupResponse](ctx, t, c, syncRequest(5, "nobody", member, 1)).ErrorCode, 25},
		{"committing in another generation", ask[*kmsg.OffsetCommitResponse](ctx, t, c, &kmsg.OffsetCommitRequest{Version: 9, Group: "workers", MemberID: member, Generation: 9, Topics: []kmsg.OffsetCommitRequestTopic{{Topic: "orders", Partitions: []kmsg.OffsetCommitRequestTopicPartition{{Partition: 0, Offset: 1}}}}}).Topics[0].Partitions[0].ErrorCode, 22},
		{"committing to a group that is not there", ask[*kmsg.OffsetCommitResponse](ctx, t, c, &kmsg.OffsetCommitRequest{Version: 9, Group: "nobody", MemberID: member, Generation: 1, Topics: []kmsg.OffsetCommitRequestTopic{{Topic: "orders", Partitions: []kmsg.OffsetCommitRequestTopicPartition{{Partition: 0, Offset: 1}}}}}).Topics[0].Partitions[0].ErrorCode, 25},
	}
	for _, s := range steps {
		if s.got != s.want {
			t.Errorf("%s: error %d, want %d", s.name, s.got, s.want)
		}
	}
	// A member of another kind of group is refused.
	other := joinRequest(9, "workers", member, "x")
	other.ProtocolType = "connect"
	if joined := ask[*kmsg.JoinGroupResponse](ctx, t, c, other); joined.ErrorCode != 23 {
		t.Errorf("joining as another kind of group: error %d, want 23", joined.ErrorCode)
	}
}
