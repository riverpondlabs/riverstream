package kafka_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// answer is what a request made on a goroutine came back with.
type answer[P kmsg.Response] struct {
	resp P
	err  error
}

// askElsewhere makes a request that waits on another member's, and hands the
// answer back on the channel: the test goes on to make that other request.
func askElsewhere[P kmsg.Response](ctx context.Context, c *kafkaclient.Client, req kmsg.Request) <-chan answer[P] {
	done := make(chan answer[P], 1)
	go func() {
		resp, err := c.Request(ctx, req)
		if err != nil {
			done <- answer[P]{err: err}
			return
		}
		done <- answer[P]{resp: resp.(P)}
	}()
	return done
}

// A second member joins, and the group gathers again with them both. One
// leaves, and it gathers again with what is left, until none is.
func TestConsumerGroupRebalances(t *testing.T) {
	b := groupBroker(t)
	one, two := dial(t, b), dial(t, b)
	ctx := context.Background()

	member := join(ctx, t, one, 9, "workers", "", "one").MemberID
	if joined := join(ctx, t, one, 9, "workers", member, "one"); joined.Generation != 1 {
		t.Fatalf("the first generation: %+v", joined)
	}
	ask[*kmsg.SyncGroupResponse](ctx, t, one, syncRequest(5, "workers", member, 1, kmsg.SyncGroupRequestGroupAssignment{MemberID: member, MemberAssignment: []byte("all")}))

	// A second member comes. New to the broker, it is given an id, and the
	// group starts gathering again as soon as it asks: the first member
	// hears of that from its heartbeat.
	other := join(ctx, t, two, 9, "workers", "", "two").MemberID
	if hb := heartbeat(ctx, t, one, "workers", member, 1); hb.ErrorCode != 27 {
		t.Fatalf("a heartbeat once another member came: error %d, want 27", hb.ErrorCode)
	}

	// Both join again, and both are answered once the group has them both.
	// The leader, still the first member, is handed every member's
	// subscription to assign by; the other is told of the generation alone.
	theirs := askElsewhere[*kmsg.JoinGroupResponse](ctx, two, joinRequest(9, "workers", other, "two"))
	mine := join(ctx, t, one, 9, "workers", member, "one")
	theirsGot := <-theirs
	if theirsGot.err != nil {
		t.Fatalf("the second member's join: %v", theirsGot.err)
	}
	for _, joined := range []*kmsg.JoinGroupResponse{mine, theirsGot.resp} {
		if joined.ErrorCode != 0 || joined.Generation != 2 || joined.LeaderID != member {
			t.Errorf("the second generation: %+v", joined)
		}
	}
	if len(mine.Members) != 2 {
		t.Errorf("the leader is handed %+v, want both members", mine.Members)
	}
	for _, m := range mine.Members {
		if want := map[string]string{member: "one", other: "two"}[m.MemberID]; string(m.ProtocolMetadata) != want {
			t.Errorf("member %s subscribes %q, want %q", m.MemberID, m.ProtocolMetadata, want)
		}
	}
	if len(theirsGot.resp.Members) != 0 {
		t.Errorf("the other member is handed %+v, want nothing", theirsGot.resp.Members)
	}

	// The leader hands in an assignment each, and each gets its own once it
	// has. The other's sync waits for the leader's, and comes back with it.
	theirSync := askElsewhere[*kmsg.SyncGroupResponse](ctx, two, syncRequest(5, "workers", other, 2))
	mySync := ask[*kmsg.SyncGroupResponse](ctx, t, one, syncRequest(5, "workers", member, 2,
		kmsg.SyncGroupRequestGroupAssignment{MemberID: member, MemberAssignment: []byte("the even")},
		kmsg.SyncGroupRequestGroupAssignment{MemberID: other, MemberAssignment: []byte("the odd")},
	))
	theirSyncGot := <-theirSync
	if mySync.ErrorCode != 0 || string(mySync.MemberAssignment) != "the even" {
		t.Errorf("the leader's sync: %+v", mySync)
	}
	if theirSyncGot.err != nil {
		t.Fatalf("the other's sync: %v", theirSyncGot.err)
	}
	if got := theirSyncGot.resp; got.ErrorCode != 0 || string(got.MemberAssignment) != "the odd" {
		t.Errorf("the other's sync: %+v", got)
	}
	// A sync that comes again gets the assignment the member already has.
	if got := ask[*kmsg.SyncGroupResponse](ctx, t, two, syncRequest(5, "workers", other, 2)); got.ErrorCode != 0 || string(got.MemberAssignment) != "the odd" {
		t.Errorf("syncing again: %+v", got)
	}

	// The second leaves, naming itself as the versions from 3 have it. The
	// group is left to gather again, which the first hears of.
	left := ask[*kmsg.LeaveGroupResponse](ctx, t, two, &kmsg.LeaveGroupRequest{Version: 3, Group: "workers", Members: []kmsg.LeaveGroupRequestMember{{MemberID: other}}})
	if left.ErrorCode != 0 || len(left.Members) != 1 || left.Members[0].MemberID != other || left.Members[0].ErrorCode != 0 {
		t.Errorf("leaving: %+v", left)
	}
	if hb := heartbeat(ctx, t, one, "workers", member, 2); hb.ErrorCode != 27 {
		t.Errorf("a heartbeat once the other left: error %d, want 27", hb.ErrorCode)
	}
	if joined := join(ctx, t, one, 9, "workers", member, "one"); joined.ErrorCode != 0 || joined.Generation != 3 || len(joined.Members) != 1 {
		t.Errorf("the third generation: %+v", joined)
	}
	ask[*kmsg.SyncGroupResponse](ctx, t, one, syncRequest(5, "workers", member, 3, kmsg.SyncGroupRequestGroupAssignment{MemberID: member, MemberAssignment: []byte("all again")}))

	// The last member leaves, in the form the versions before 3 have, and
	// the group is empty: it keeps its positions, and can be deleted.
	if left := ask[*kmsg.LeaveGroupResponse](ctx, t, one, &kmsg.LeaveGroupRequest{Version: 2, Group: "workers", MemberID: member}); left.ErrorCode != 0 {
		t.Errorf("the last member leaving: error %d", left.ErrorCode)
	}
	if described := ask[*kmsg.DescribeGroupsResponse](ctx, t, one, &kmsg.DescribeGroupsRequest{Groups: []string{"workers"}}).Groups[0]; described.State != "Empty" || len(described.Members) != 0 {
		t.Errorf("the group is %+v, want Empty", described)
	}
	if listed := ask[*kmsg.ListGroupsResponse](ctx, t, one, &kmsg.ListGroupsRequest{Version: 4, StatesFilter: []string{"Empty"}}); len(listed.Groups) != 1 || listed.Groups[0].Group != "workers" {
		t.Errorf("the empty groups are %+v, want workers", listed.Groups)
	}
	if deleted := ask[*kmsg.DeleteGroupsResponse](ctx, t, one, &kmsg.DeleteGroupsRequest{Version: 2, Groups: []string{"workers"}}).Groups[0]; deleted.ErrorCode != 0 {
		t.Errorf("deleting the empty group: error %d", deleted.ErrorCode)
	}
	if described := ask[*kmsg.DescribeGroupsResponse](ctx, t, one, &kmsg.DescribeGroupsRequest{Groups: []string{"workers"}}).Groups[0]; described.State != "Dead" {
		t.Errorf("the deleted group is %+v, want Dead", described)
	}
	if deleted := ask[*kmsg.DeleteGroupsResponse](ctx, t, one, &kmsg.DeleteGroupsRequest{Version: 2, Groups: []string{"workers"}}).Groups[0]; deleted.ErrorCode != 69 {
		t.Errorf("deleting it again: error %d, want 69", deleted.ErrorCode)
	}

	// Leaving a group one is not of is refused for the member, alone.
	left = ask[*kmsg.LeaveGroupResponse](ctx, t, one, &kmsg.LeaveGroupRequest{Version: 5, Group: "workers", Members: []kmsg.LeaveGroupRequestMember{{MemberID: "ghost"}}})
	if left.ErrorCode != 0 || len(left.Members) != 1 || left.Members[0].MemberID != "ghost" || left.Members[0].ErrorCode != 25 {
		t.Errorf("a member not of the group leaving: %+v", left)
	}
	if left := ask[*kmsg.LeaveGroupResponse](ctx, t, one, &kmsg.LeaveGroupRequest{Version: 2, Group: "gone", MemberID: "a"}); left.ErrorCode != 25 {
		t.Errorf("leaving a group that is not there: error %d, want 25", left.ErrorCode)
	}
}

// Before version 1 an OffsetCommit names no member: anyone may keep
// positions in a group that has no members, as a client outside the group
// protocol does.
func TestOffsetCommitWithoutAMember(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)

	commit := func(version int16, note *string) *kmsg.OffsetCommitResponse {
		return ask[*kmsg.OffsetCommitResponse](ctx, t, c, &kmsg.OffsetCommitRequest{
			// Before version 1 there is no generation to name; after
			// it, one below zero says the commit is of no member.
			Version:    version,
			Generation: -1,
			Group:      "simple",
			Topics:     []kmsg.OffsetCommitRequestTopic{{Topic: "orders", Partitions: []kmsg.OffsetCommitRequestTopicPartition{{Partition: 0, Offset: 3, Metadata: note}}}},
		})
	}
	if resp := commit(0, nil); len(resp.Topics) != 1 || resp.Topics[0].Partitions[0].ErrorCode != 0 {
		t.Errorf("committing in version 0: %+v", resp.Topics)
	}
	for _, version := range []int16{0, 1, 9} {
		positions := committed(ctx, t, c, version, "simple", "orders", 0)
		if len(positions) != 1 {
			continue
		}
		wantPosition(t, fmt.Sprintf("version %d", version), positions[0], 3, "")
	}
	// After it, a generation below zero is how a commit says it is of no
	// member. A note has a size limit, wherever it is committed.
	if resp := ask[*kmsg.OffsetCommitResponse](ctx, t, c, &kmsg.OffsetCommitRequest{Version: 9, Group: "simple", Generation: -1, Topics: []kmsg.OffsetCommitRequestTopic{{Topic: "orders", Partitions: []kmsg.OffsetCommitRequestTopicPartition{{Partition: 0, Offset: 4}}}}}); resp.Topics[0].Partitions[0].ErrorCode != 0 {
		t.Errorf("committing with no generation: error %d", resp.Topics[0].Partitions[0].ErrorCode)
	}
	if resp := commit(9, ptr(strings.Repeat("n", 5000))); resp.Topics[0].Partitions[0].ErrorCode != 12 {
		t.Errorf("a note over the limit: error %d, want 12", resp.Topics[0].Partitions[0].ErrorCode)
	}
	// A group that only keeps positions is deleted, as an empty one is.
	if deleted := ask[*kmsg.DeleteGroupsResponse](ctx, t, c, &kmsg.DeleteGroupsRequest{Version: 2, Groups: []string{"simple"}}).Groups[0]; deleted.ErrorCode != 0 {
		t.Errorf("deleting the group: error %d", deleted.ErrorCode)
	}
	if positions := committed(ctx, t, c, 9, "simple", "orders", 0); len(positions) != 1 {
		t.Errorf("a deleted group's positions are %+v", positions)
	} else {
		wantPosition(t, "a deleted group", positions[0], -1, "")
	}
}
