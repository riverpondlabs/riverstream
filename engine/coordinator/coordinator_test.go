package coordinator

import (
	"context"
	stderrors "errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
)

// The timeouts the test members ask for.
const (
	session    = 10 * time.Second
	rebalance  = 20 * time.Second
	initialGap = 3 * time.Second // the coordinator's default initial delay
)

// newCoordinator returns a coordinator over an empty in-memory backend.
func newCoordinator(t *testing.T, cfg Config) (*Coordinator, *mem.Backend) {
	t.Helper()
	backend := mem.New()
	c, err := New(cfg, backend, backend)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// A member's id is what it calls itself, which keeps the tests legible.
	c.newID = func(clientID string) string { return clientID }
	return c, backend
}

// protocols returns the member's data for each protocol: its own name with
// the protocol's, so that a leader can be seen to have been given it.
func protocols(memberID string, names ...string) []Protocol {
	var out []Protocol
	for _, name := range names {
		out = append(out, Protocol{Name: name, Metadata: []byte(name + "@" + memberID)})
	}
	return out
}

// joinOf is a request for a dynamic member to join. It comes with no id, as
// a member does the first time; the coordinator gives it one, which is the
// member's client id in these tests, so that a member that is already in the
// group rejoins under the id it has.
func joinOf(group, memberID string, names ...string) JoinRequest {
	return JoinRequest{
		Group:            group,
		ProtocolType:     "consumer",
		Protocols:        protocols(memberID, names...),
		SessionTimeout:   session,
		RebalanceTimeout: rebalance,
		ClientID:         memberID,
		ClientHost:       "/host-" + memberID,
	}
}

// joining runs a join, which may wait for other members, and returns where
// its answer comes.
func joining(ctx context.Context, c *Coordinator, req JoinRequest) <-chan JoinResult {
	answer := make(chan JoinResult, 1)
	go func() { answer <- c.Join(ctx, req) }()
	return answer
}

// syncing runs a sync, which may wait for the leader, and returns where its
// answer comes.
func syncing(ctx context.Context, c *Coordinator, req SyncRequest) <-chan SyncResult {
	answer := make(chan SyncResult, 1)
	go func() { answer <- c.Sync(ctx, req) }()
	return answer
}

// expectJoin fails the test unless the join went through in the generation.
func expectJoin(t *testing.T, r JoinResult, generation int32) {
	t.Helper()
	if r.Err != nil {
		t.Fatalf("join of %q: %v", r.MemberID, r.Err)
	}
	if r.Generation != generation {
		t.Fatalf("join of %q is in generation %d, want %d", r.MemberID, r.Generation, generation)
	}
}

// settle has members join a group and sync, and returns the leader's join
// answer and the generation they settled in.
func settle(ctx context.Context, t *testing.T, c *Coordinator, group string, ids ...string) (JoinResult, int32) {
	t.Helper()
	reqs := make([]JoinRequest, len(ids))
	for i, id := range ids {
		reqs[i] = joinOf(group, id, "range")
	}
	return settleAs(ctx, t, c, reqs...)
}

// settleAs is settle for the requests given, which say what timeouts their
// members ask for.
func settleAs(ctx context.Context, t *testing.T, c *Coordinator, reqs ...JoinRequest) (JoinResult, int32) {
	t.Helper()
	group := reqs[0].Group
	var answers []<-chan JoinResult
	for _, req := range reqs {
		answers = append(answers, joining(ctx, c, req))
	}
	results := make([]JoinResult, len(reqs))
	for i, answer := range answers {
		results[i] = <-answer
		expectJoin(t, results[i], 1)
	}
	generation := results[0].Generation
	var leader JoinResult
	for _, r := range results {
		if r.MemberID == r.Leader {
			leader = r
		}
	}
	if leader.MemberID == "" {
		t.Fatalf("no member was made the leader: %+v", results)
	}
	var assignments []Assignment
	for _, req := range reqs {
		assignments = append(assignments, Assignment{MemberID: req.ClientID, Bytes: []byte("assigned-" + req.ClientID)})
	}
	if got := c.Sync(ctx, SyncRequest{Group: group, MemberID: leader.MemberID, Generation: generation, Assignments: assignments}); got.Err != nil {
		t.Fatalf("the leader's sync: %v", got.Err)
	}
	for _, r := range results {
		if r.MemberID == leader.MemberID {
			continue
		}
		got := c.Sync(ctx, SyncRequest{Group: group, MemberID: r.MemberID, Generation: generation})
		if got.Err != nil || string(got.Assignment) != "assigned-"+r.MemberID {
			t.Fatalf("the sync of %q = %+v, want its assignment", r.MemberID, got)
		}
	}
	return leader, generation
}

// stateOf is the group's state as the coordinator describes it.
func stateOf(ctx context.Context, c *Coordinator, group string) GroupDescription {
	return c.Describe(ctx, []string{group})[0]
}

func TestOneMemberJoinsAndSyncs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})

		// The first member of a group waits out the initial delay
		// alone, in case others are starting with it.
		start := time.Now()
		answer := joining(ctx, c, joinOf("g", "a", "range"))
		r := <-answer
		if elapsed := time.Since(start); elapsed != initialGap {
			t.Errorf("the first member waited %v, want the initial delay %v", elapsed, initialGap)
		}
		expectJoin(t, r, 1)
		if r.Leader != "a" || r.ProtocolName != "range" || r.ProtocolType != "consumer" {
			t.Errorf("the only member's join = %+v, want the leader of a consumer group running range", r)
		}
		if len(r.Members) != 1 || r.Members[0].MemberID != "a" || string(r.Members[0].Metadata) != "range@a" {
			t.Errorf("the leader was given %+v, want a's subscription", r.Members)
		}
		if stateOf(ctx, c, "g").State != CompletingRebalance {
			t.Errorf("after the join the group is %s, want CompletingRebalance", stateOf(ctx, c, "g").State)
		}

		got := c.Sync(ctx, SyncRequest{Group: "g", MemberID: "a", Generation: 1, Assignments: []Assignment{{MemberID: "a", Bytes: []byte("all of it")}}})
		if got.Err != nil || string(got.Assignment) != "all of it" || got.Generation != 1 {
			t.Errorf("the sync = %+v, want its assignment in generation 1", got)
		}
		d := stateOf(ctx, c, "g")
		if d.State != Stable || len(d.Members) != 1 || d.Members[0].MemberID != "a" || string(d.Members[0].Assignment) != "all of it" ||
			string(d.Members[0].Metadata) != "range@a" || d.Members[0].ClientID != "a" || d.Members[0].ClientHost != "/host-a" {
			t.Errorf("the group is described as %+v", d)
		}
		// A sync that comes again gets the assignment it has.
		if again := c.Sync(ctx, SyncRequest{Group: "g", MemberID: "a", Generation: 1}); again.Err != nil || string(again.Assignment) != "all of it" {
			t.Errorf("a second sync = %+v, want the assignment again", again)
		}
		// A member of a settled group coming back as it was does not
		// start a new round.
		start = time.Now()
		back := c.Join(ctx, joinOf("g", "a", "range"))
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("a member coming back as it was waited %v", elapsed)
		}
		expectJoin(t, back, 1)

		if err := c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "a", Generation: 1}); err != nil {
			t.Errorf("a heartbeat of a settled group: %v", err)
		}
		synctest.Wait()
	})
}

func TestMembersJoiningTogetherWaitForTheInitialDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})

		start := time.Now()
		a := joining(ctx, c, joinOf("g", "a", "range"))
		time.Sleep(time.Second)
		b := joining(ctx, c, joinOf("g", "b", "range"))
		// The second member, joining during the wait, puts the end off by
		// another initial delay.
		ra := <-a
		if elapsed := time.Since(start); elapsed != 2*initialGap {
			t.Errorf("the first member waited %v, want %v", elapsed, 2*initialGap)
		}
		rb := <-b
		expectJoin(t, ra, 1)
		expectJoin(t, rb, 1)
		if ra.Leader != "a" || rb.Leader != "a" {
			t.Errorf("the leaders are %q and %q, want a: the first to have joined", ra.Leader, rb.Leader)
		}
		if len(ra.Members) != 2 || len(rb.Members) != 0 {
			t.Errorf("the leader was given %d members and the other %d, want 2 and none", len(ra.Members), len(rb.Members))
		}
		synctest.Wait()
	})
}

func TestANewMemberStartsANewRound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, backend := newCoordinator(t, Config{})
		settle(ctx, t, c, "g", "a")

		// A second member joins: the round is open again, and a is told
		// so by its heartbeat.
		start := time.Now()
		b := joining(ctx, c, joinOf("g", "b", "range"))
		synctest.Wait() // b has joined, and is waiting for a.
		if err := c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "a", Generation: 1}); !stderrors.Is(err, errors.RebalanceInProgress) {
			t.Fatalf("the heartbeat of a settled member while another joins: err = %v, want RebalanceInProgress", err)
		}
		if got := c.Sync(ctx, SyncRequest{Group: "g", MemberID: "a", Generation: 1}); !stderrors.Is(got.Err, errors.RebalanceInProgress) {
			t.Errorf("a sync while the group gathers again: err = %v, want RebalanceInProgress", got.Err)
		}
		// A member may still commit in the generation it is in while the
		// group gathers: what it read before it rejoins is for it to hand
		// over, and the position is how.
		if _, err := backend.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1}); err != nil {
			t.Fatalf("CreateStream: %v", err)
		}
		position := store.OffsetCommit{Partition: domain.PartitionRef{Stream: "orders", Partition: 0}, Offset: 3}
		if committed := c.Commit(ctx, CommitRequest{Group: "g", MemberID: "a", Generation: 1, Commits: []store.OffsetCommit{position}}); committed[0].Err != nil {
			t.Errorf("a commit while the group gathers: %v", committed[0].Err)
		}
		// A round of a group that was not empty waits for no one it has:
		// once a has rejoined, it is over.
		a := joining(ctx, c, joinOf("g", "a", "range"))
		ra, rb := <-a, <-b
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("the new round took %v, want no time once everyone had rejoined", elapsed)
		}
		expectJoin(t, ra, 2)
		expectJoin(t, rb, 2)
		if ra.Leader != "a" || len(ra.Members) != 2 || len(rb.Members) != 0 {
			t.Errorf("in the new round the leader is %q with %d members, and b has %d; want a with 2 and none", ra.Leader, len(ra.Members), len(rb.Members))
		}
		// While the group waits for assignments, nothing may be
		// committed: what was read is being assigned again.
		committed := c.Commit(ctx, CommitRequest{Group: "g", MemberID: "a", Generation: 2, Commits: []store.OffsetCommit{{Partition: domain.PartitionRef{Stream: "orders", Partition: 0}, Offset: 1}}})
		if !stderrors.Is(committed[0].Err, errors.RebalanceInProgress) {
			t.Errorf("a commit while the group waits for assignments: err = %v, want RebalanceInProgress", committed[0].Err)
		}
		synctest.Wait()
	})
}

func TestAMemberThatLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		settle(ctx, t, c, "g", "a", "b")

		if left := c.Leave(ctx, LeaveRequest{Group: "g", Members: []LeavingMember{{MemberID: "a"}, {MemberID: "nobody"}}}); left[0].Err != nil || !stderrors.Is(left[1].Err, errors.UnknownMember) {
			t.Errorf("leaving = %+v, want a gone and nobody unknown", left)
		}
		if err := c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "b", Generation: 1}); !stderrors.Is(err, errors.RebalanceInProgress) {
			t.Fatalf("the heartbeat of the member left: err = %v, want RebalanceInProgress", err)
		}
		rb := <-joining(ctx, c, joinOf("g", "b", "range"))
		expectJoin(t, rb, 2)
		if rb.Leader != "b" || len(rb.Members) != 1 {
			t.Errorf("b's join = %+v, want the leader of a group of itself", rb)
		}
		// When the last member leaves, the group is empty, and can be
		// deleted.
		c.Leave(ctx, LeaveRequest{Group: "g", Members: []LeavingMember{{MemberID: "b"}}})
		if d := stateOf(ctx, c, "g"); d.State != Empty || len(d.Members) != 0 {
			t.Errorf("with everyone gone the group is %+v, want it empty", d)
		}
		if deleted := c.Delete(ctx, []string{"g", "g", "missing"})[0]; deleted.Err != nil {
			t.Errorf("deleting an empty group: %v", deleted.Err)
		}
		if d := stateOf(ctx, c, "g"); d.State != Dead {
			t.Errorf("after the delete the group is %s, want Dead", d.State)
		}
		synctest.Wait()
	})
}

func TestAMemberThatIsNotHeardFromLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		settle(ctx, t, c, "g", "a", "b")
		beat := func() error {
			return c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "a", Generation: 1})
		}
		// b is never heard from again. a keeps in touch: within b's
		// session of 10 seconds, all is well.
		time.Sleep(5 * time.Second)
		if err := beat(); err != nil {
			t.Fatalf("a's heartbeat while b's session runs on: %v", err)
		}
		// Past it, b is gone and the group gathers again, which a is told.
		time.Sleep(6 * time.Second)
		if err := beat(); !stderrors.Is(err, errors.RebalanceInProgress) {
			t.Fatalf("a's heartbeat after b's session ended: err = %v, want RebalanceInProgress", err)
		}
		ra := <-joining(ctx, c, joinOf("g", "a", "range"))
		expectJoin(t, ra, 2)
		if len(ra.Members) != 1 {
			t.Errorf("a was given %+v, want a's subscription alone", ra.Members)
		}
		if err := c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "b", Generation: 1}); !stderrors.Is(err, errors.UnknownMember) {
			t.Errorf("b's heartbeat: err = %v, want UnknownMember", err)
		}
		synctest.Wait()
	})
}

// A member that does not rejoin leaves the group when its session ends, as it
// would from a settled group, and the round ends there: everyone who did join
// is not kept waiting for the rebalance timeout.
func TestAMemberThatDoesNotRejoinLeavesWhenItsSessionEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		settle(ctx, t, c, "g", "a", "b")
		// A new member starts a round. a rejoins; b never does.
		start := time.Now()
		cJoin := joining(ctx, c, joinOf("g", "c", "range"))
		time.Sleep(time.Second)
		aJoin := joining(ctx, c, joinOf("g", "a", "range"))
		rc := <-cJoin
		ra := <-aJoin
		// The round ends when b's session, which began as the group
		// settled, has run its ten seconds.
		if elapsed := time.Since(start); elapsed != session {
			t.Errorf("the round ended after %v, want b's session of %v", elapsed, session)
		}
		expectJoin(t, ra, 2)
		expectJoin(t, rc, 2)
		if d := stateOf(ctx, c, "g"); len(d.Members) != 2 {
			t.Errorf("the group has %+v, want a and c alone", d.Members)
		}
		synctest.Wait()
	})
}

// A round keeps those in it to its end. A member that does not rejoin, and
// whose session outlasts the round, is kept to the rebalance timeout; and one
// that is waiting for its join is kept past its own session, since it is
// there by the very request.
func TestARoundKeepsThoseInItToItsEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		// b's session is a minute, longer than a round may last.
		b := joinOf("g", "b", "range")
		b.SessionTimeout = time.Minute
		settleAs(ctx, t, c, joinOf("g", "a", "range"), b)
		start := time.Now()
		cJoin := joining(ctx, c, joinOf("g", "c", "range"))
		time.Sleep(time.Second)
		aJoin := joining(ctx, c, joinOf("g", "a", "range"))
		rc := <-cJoin
		ra := <-aJoin
		// The round ends when b's time to rejoin runs out, twenty seconds
		// after the round began. a's own session ended meanwhile.
		if elapsed := time.Since(start); elapsed != rebalance {
			t.Errorf("the round ended after %v, want the rebalance timeout %v", elapsed, rebalance)
		}
		expectJoin(t, ra, 2)
		expectJoin(t, rc, 2)
		if d := stateOf(ctx, c, "g"); len(d.Members) != 2 {
			t.Errorf("the group has %+v, want a and c alone", d.Members)
		}
		synctest.Wait()
	})
}

// A member that is heard from in a round, by a heartbeat, keeps its place
// until it rejoins, past the session it had.
func TestAMemberThatIsHeardFromInARoundKeepsItsPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		settle(ctx, t, c, "g", "a", "b")
		// A new member starts a round. a rejoins at once; b is nine
		// seconds into its session when it says it is still there, and
		// rejoins three seconds after its session would have ended.
		start := time.Now()
		cJoin := joining(ctx, c, joinOf("g", "c", "range"))
		time.Sleep(time.Second)
		aJoin := joining(ctx, c, joinOf("g", "a", "range"))
		time.Sleep(session - 2*time.Second)
		beat := c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "b", Generation: 1})
		if !stderrors.Is(beat, errors.RebalanceInProgress) {
			t.Fatalf("b's heartbeat in the round: %v, want RebalanceInProgress", beat)
		}
		time.Sleep(4 * time.Second)
		bJoin := joining(ctx, c, joinOf("g", "b", "range"))
		ra, rb, rc := <-aJoin, <-bJoin, <-cJoin
		if elapsed := time.Since(start); elapsed != session+3*time.Second {
			t.Errorf("the round ended after %v, want when b rejoined, %v", elapsed, session+3*time.Second)
		}
		expectJoin(t, ra, 2)
		expectJoin(t, rb, 2)
		expectJoin(t, rc, 2)
		if d := stateOf(ctx, c, "g"); len(d.Members) != 3 {
			t.Errorf("the group has %+v, want a, b and c", d.Members)
		}
		synctest.Wait()
	})
}

// A leader that never syncs leaves the group when its session ends, and the
// rest gathers again at that moment, and not at the rebalance timeout.
func TestALeaderThatNeverSyncs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		a := joining(ctx, c, joinOf("g", "a", "range"))
		b := joining(ctx, c, joinOf("g", "b", "range"))
		ra, rb := <-a, <-b
		expectJoin(t, ra, 1)
		expectJoin(t, rb, 1)
		// Whichever of the two is the leader never syncs. The other syncs
		// and waits for the leader's assignments, which never come, past
		// its own session: it is there by its sync.
		leader, follower := ra, rb
		if rb.MemberID == rb.Leader {
			leader, follower = rb, ra
		}
		start := time.Now()
		sync := syncing(ctx, c, SyncRequest{Group: "g", MemberID: follower.MemberID, Generation: 1})
		got := <-sync
		if elapsed := time.Since(start); elapsed != session {
			t.Errorf("the follower's sync waited %v, want the leader's session of %v", elapsed, session)
		}
		if !stderrors.Is(got.Err, errors.RebalanceInProgress) {
			t.Errorf("the follower's sync = %+v, want RebalanceInProgress once the leader's session ended", got)
		}
		// The leader is out of the group, and the follower has it to
		// itself.
		if d := stateOf(ctx, c, "g"); len(d.Members) != 1 || d.Members[0].MemberID != follower.MemberID {
			t.Errorf("the group has %+v, want %s alone", d.Members, follower.MemberID)
		}
		_ = leader
		back := <-joining(ctx, c, joinOf("g", follower.MemberID, "range"))
		expectJoin(t, back, 2)
		if back.Leader != follower.MemberID {
			t.Errorf("the leader is %q, want %s", back.Leader, follower.MemberID)
		}
		synctest.Wait()
	})
}

// A leader that never syncs, and whose session outlasts the sync phase, is
// kept to the rebalance timeout.
func TestALeaderWhoseSessionOutlastsThePhaseNeverSyncs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		// Both ask for a session of a minute, longer than the phase may
		// last.
		long := func(id string) JoinRequest {
			req := joinOf("g", id, "range")
			req.SessionTimeout = time.Minute
			return req
		}
		a := joining(ctx, c, long("a"))
		b := joining(ctx, c, long("b"))
		ra, rb := <-a, <-b
		expectJoin(t, ra, 1)
		expectJoin(t, rb, 1)
		// The leader never syncs. The other syncs, and waits for the
		// assignments, which never come, until the phase's time runs out.
		follower := ra
		if rb.MemberID != rb.Leader {
			follower = rb
		}
		start := time.Now()
		sync := syncing(ctx, c, SyncRequest{Group: "g", MemberID: follower.MemberID, Generation: 1})
		got := <-sync
		if elapsed := time.Since(start); elapsed != rebalance {
			t.Errorf("the follower's sync waited %v, want the rebalance timeout %v", elapsed, rebalance)
		}
		if !stderrors.Is(got.Err, errors.RebalanceInProgress) {
			t.Errorf("the follower's sync = %+v, want RebalanceInProgress once the leader's time ran out", got)
		}
		if d := stateOf(ctx, c, "g"); len(d.Members) != 1 || d.Members[0].MemberID != follower.MemberID {
			t.Errorf("the group has %+v, want %s alone", d.Members, follower.MemberID)
		}
		synctest.Wait()
	})
}

// A sync phase may outlast the sessions of the members waiting in it. The
// group that comes out of it is settled, with them in it, each with a whole
// session to be heard in.
func TestASyncPhaseThatOutlastsASessionSettles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		// a, the first to join, is the leader, and has the session to take
		// its time bringing the assignments. b and c have ten seconds.
		leader := joinOf("g", "a", "range")
		leader.SessionTimeout = time.Minute
		a := joining(ctx, c, leader)
		time.Sleep(time.Second)
		b := joining(ctx, c, joinOf("g", "b", "range"))
		d := joining(ctx, c, joinOf("g", "c", "range"))
		ra, rb, rc := <-a, <-b, <-d
		expectJoin(t, ra, 1)
		expectJoin(t, rb, 1)
		expectJoin(t, rc, 1)
		if ra.MemberID != ra.Leader {
			t.Fatalf("the leader is %q, want a, the first to have joined", ra.Leader)
		}
		// b and c sync at once, and wait: the leader takes five seconds
		// longer than their session.
		sb := syncing(ctx, c, SyncRequest{Group: "g", MemberID: "b", Generation: 1})
		sc := syncing(ctx, c, SyncRequest{Group: "g", MemberID: "c", Generation: 1})
		time.Sleep(session + 5*time.Second)
		got := c.Sync(ctx, SyncRequest{Group: "g", MemberID: "a", Generation: 1, Assignments: []Assignment{
			{MemberID: "a", Bytes: []byte("assigned-a")},
			{MemberID: "b", Bytes: []byte("assigned-b")},
			{MemberID: "c", Bytes: []byte("assigned-c")},
		}})
		if got.Err != nil {
			t.Fatalf("the leader's sync: %v", got.Err)
		}
		if r := <-sb; r.Err != nil || string(r.Assignment) != "assigned-b" {
			t.Errorf("b's sync = %+v, want its assignment", r)
		}
		if r := <-sc; r.Err != nil || string(r.Assignment) != "assigned-c" {
			t.Errorf("c's sync = %+v, want its assignment", r)
		}
		if d := stateOf(ctx, c, "g"); d.State != Stable || len(d.Members) != 3 {
			t.Fatalf("the group is %s with %+v, want Stable with a, b and c", d.State, d.Members)
		}
		// b and c have a session to say they are there.
		time.Sleep(session - time.Second)
		for _, id := range []string{"b", "c"} {
			if err := c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: id, Generation: 1}); err != nil {
				t.Errorf("%s's heartbeat in the settled group: %v", id, err)
			}
		}
		synctest.Wait()
	})
}

func TestANewMemberMayBeToldItsIDFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		req := joinOf("g", "newbie", "range")
		req.KnownMemberIDRequired = true

		// The member is given an id, and the round is held open for it.
		start := time.Now()
		r := c.Join(ctx, req)
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("being told its id took %v", elapsed)
		}
		if !stderrors.Is(r.Err, errors.MemberIDRequired) || r.MemberID != "newbie" {
			t.Errorf("the first join = %+v, want MemberIDRequired and an id of its own", r)
		}
		if d := stateOf(ctx, c, "g"); d.State != PreparingRebalance {
			t.Errorf("the group is %s, want it gathering", d.State)
		}
		// It comes back with the id, and the round ends after the initial
		// delay, as it would have without the detour.
		req.MemberID = r.MemberID
		answer := joining(ctx, c, req)
		back := <-answer
		expectJoin(t, back, 1)
		if elapsed := time.Since(start); elapsed != initialGap {
			t.Errorf("the member waited %v in all, want the initial delay %v", elapsed, initialGap)
		}

		// A member told its id that never comes back gives up after its
		// session, and the group is left empty.
		other := joinOf("h", "", "range")
		other.KnownMemberIDRequired = true
		c.Join(ctx, other)
		time.Sleep(session)
		if d := stateOf(ctx, c, "h"); d.State != Empty {
			t.Errorf("a group whose only member never came back is %s, want Empty", d.State)
		}
		synctest.Wait()
	})
}

func TestAStaticMemberKeepsItsPlace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		req := joinOf("g", "static-a", "range")
		req.InstanceID = "instance-a"
		r := <-joining(ctx, c, req)
		expectJoin(t, r, 1)
		if r.MemberID != "static-a" {
			t.Errorf("the static member's id is %q, want the one made from its client id", r.MemberID)
		}
		if got := c.Sync(ctx, SyncRequest{Group: "g", MemberID: r.MemberID, InstanceID: "instance-a", Generation: 1, Assignments: []Assignment{{MemberID: r.MemberID, Bytes: []byte("the same")}}}); got.Err != nil {
			t.Fatalf("the sync: %v", got.Err)
		}

		// It restarts, and comes back with no id: it is the member it was,
		// with the assignment it had, and the group does not settle again.
		start := time.Now()
		back := <-joining(ctx, c, req)
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("a static member coming back waited %v", elapsed)
		}
		expectJoin(t, back, 1)
		if back.MemberID != r.MemberID {
			t.Errorf("the static member came back as %q, want %q", back.MemberID, r.MemberID)
		}
		// A member that is not in the group is unknown, whoever's instance
		// it names. A member that is in it, and names an instance that is
		// not its own, is fenced. So is a join that names the instance
		// with another member's id.
		if err := c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "somebody-else", InstanceID: "instance-a", Generation: 1}); !stderrors.Is(err, errors.UnknownMember) {
			t.Errorf("a heartbeat of a member that is not there: err = %v, want UnknownMember", err)
		}
		if err := c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: r.MemberID, InstanceID: "instance-b", Generation: 1}); !stderrors.Is(err, errors.FencedInstance) {
			t.Errorf("a heartbeat under another instance: err = %v, want FencedInstance", err)
		}
		other := joinOf("g", "somebody-else", "range")
		other.InstanceID, other.MemberID = "instance-a", "somebody-else"
		if got := c.Join(ctx, other); !stderrors.Is(got.Err, errors.FencedInstance) {
			t.Errorf("a join under another member's instance: err = %v, want FencedInstance", got.Err)
		}
		if got := c.Sync(ctx, SyncRequest{Group: "g", MemberID: r.MemberID, InstanceID: "instance-b", Generation: 1}); !stderrors.Is(got.Err, errors.FencedInstance) {
			t.Errorf("a sync under another instance: err = %v, want FencedInstance", got.Err)
		}
		// The member itself is still in, under its own id.
		if d := stateOf(ctx, c, "g"); d.State != Stable || len(d.Members) != 1 || d.Members[0].InstanceID != "instance-a" || string(d.Members[0].Assignment) != "the same" {
			t.Errorf("the group is described as %+v", d)
		}
		synctest.Wait()
	})
}

func TestTheLeaderChoosesAProtocolEveryoneHas(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		a := joining(ctx, c, joinOf("g", "a", "range", "roundrobin"))
		b := joining(ctx, c, joinOf("g", "b", "roundrobin", "sticky"))
		ra, rb := <-a, <-b
		expectJoin(t, ra, 1)
		expectJoin(t, rb, 1)
		// roundrobin is the one both have, and so the one chosen, whichever
		// of them is the leader.
		leader, other := ra, rb
		if rb.MemberID == rb.Leader {
			leader, other = rb, ra
		}
		if leader.ProtocolName != "roundrobin" || other.ProtocolName != "roundrobin" {
			t.Errorf("the protocols are %q and %q, want roundrobin", leader.ProtocolName, other.ProtocolName)
		}
		// The leader is given everyone's data for that protocol, and the
		// other nothing.
		if len(leader.Members) != 2 || string(leader.Members[0].Metadata) != "roundrobin@a" || string(leader.Members[1].Metadata) != "roundrobin@b" {
			t.Errorf("the leader was given %+v", leader.Members)
		}
		if len(other.Members) != 0 {
			t.Errorf("a member that is not the leader was given %+v", other.Members)
		}

		// With no protocol in common, there is no group.
		x := joining(ctx, c, joinOf("h", "x", "range"))
		y := joining(ctx, c, joinOf("h", "y", "sticky"))
		rx, ry := <-x, <-y
		if !stderrors.Is(rx.Err, errors.InconsistentProtocol) || !stderrors.Is(ry.Err, errors.InconsistentProtocol) {
			t.Errorf("joins with nothing in common = %+v and %+v, want InconsistentProtocol", rx, ry)
		}
		if d := stateOf(ctx, c, "h"); d.State != Empty {
			t.Errorf("a group with no protocol in common is %s, want Empty", d.State)
		}
		synctest.Wait()
	})
}

func TestAStableMemberThatChangesItsProtocols(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		settle(ctx, t, c, "g", "a")
		// a comes back wanting something else: the group settles again.
		r := c.Join(ctx, joinOf("g", "a", "roundrobin"))
		expectJoin(t, r, 2)
		if r.ProtocolName != "roundrobin" {
			t.Errorf("the protocol is %q, want roundrobin", r.ProtocolName)
		}
		synctest.Wait()
	})
}

func TestRequestsThatAreRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		leader, generation := settle(ctx, t, c, "g", "a", "b")
		_ = leader

		cases := []struct {
			name string
			call func() error
			want errors.Code
		}{
			{"a heartbeat of a member that is not there", func() error {
				return c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "nobody", Generation: generation})
			}, errors.UnknownMember},
			{"a heartbeat of a group that is not there", func() error {
				return c.Heartbeat(ctx, HeartbeatRequest{Group: "missing", MemberID: "a", Generation: generation})
			}, errors.UnknownMember},
			{"a sync of a group that is not there", func() error {
				return c.Sync(ctx, SyncRequest{Group: "missing", MemberID: "a", Generation: generation}).Err
			}, errors.UnknownMember},
			{"a commit of a member of a group that is not there", func() error {
				return c.Commit(ctx, CommitRequest{Group: "missing", MemberID: "a", Generation: generation, Commits: []store.OffsetCommit{{Partition: domain.PartitionRef{Stream: "orders"}, Offset: 1}}})[0].Err
			}, errors.UnknownMember},
			{"leaving a group that is not there", func() error {
				return c.Leave(ctx, LeaveRequest{Group: "missing", Members: []LeavingMember{{MemberID: "a"}}})[0].Err
			}, errors.UnknownMember},
			{"a heartbeat of another generation", func() error {
				return c.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "a", Generation: generation + 1})
			}, errors.IllegalGeneration},
			{"a sync of a member that is not there", func() error {
				return c.Sync(ctx, SyncRequest{Group: "g", MemberID: "nobody", Generation: generation}).Err
			}, errors.UnknownMember},
			{"a sync of another generation", func() error {
				return c.Sync(ctx, SyncRequest{Group: "g", MemberID: "b", Generation: generation - 1}).Err
			}, errors.IllegalGeneration},
			{"a join with no protocol", func() error {
				req := joinOf("g", "c")
				return c.Join(ctx, req).Err
			}, errors.InvalidArgument},
			{"a join with a session timeout too short", func() error {
				req := joinOf("g", "c", "range")
				req.SessionTimeout = time.Second
				return c.Join(ctx, req).Err
			}, errors.InvalidSessionTimeout},
			{"a join with a session timeout too long", func() error {
				req := joinOf("g", "c", "range")
				req.SessionTimeout = time.Hour
				return c.Join(ctx, req).Err
			}, errors.InvalidSessionTimeout},
			{"a join of another kind of group", func() error {
				req := joinOf("g", "c", "range")
				req.ProtocolType = "connect"
				return c.Join(ctx, req).Err
			}, errors.InconsistentProtocol},
			{"a commit by a member that is not there", func() error {
				return c.Commit(ctx, CommitRequest{Group: "g", MemberID: "nobody", Generation: generation, Commits: []store.OffsetCommit{{Partition: domain.PartitionRef{Stream: "orders"}, Offset: 1}}})[0].Err
			}, errors.UnknownMember},
			{"a commit of another generation", func() error {
				return c.Commit(ctx, CommitRequest{Group: "g", MemberID: "a", Generation: generation + 1, Commits: []store.OffsetCommit{{Partition: domain.PartitionRef{Stream: "orders"}, Offset: 1}}})[0].Err
			}, errors.IllegalGeneration},
			{"a commit of a note too long", func() error {
				note := strings.Repeat("n", kafkaMaxOffsetMetadata+1)
				return c.Commit(ctx, CommitRequest{Group: "g", MemberID: "a", Generation: generation, Commits: []store.OffsetCommit{{Partition: domain.PartitionRef{Stream: "orders"}, Offset: 1, Metadata: &note}}})[0].Err
			}, errors.OffsetMetadataTooLarge},
			{"a commit by someone who is not of a group that has members", func() error {
				return c.Commit(ctx, CommitRequest{Group: "g", Generation: -1, Commits: []store.OffsetCommit{{Partition: domain.PartitionRef{Stream: "orders"}, Offset: 1}}})[0].Err
			}, errors.UnknownMember},
			{"a join with an id the group never gave", func() error {
				req := joinOf("g", "made-up", "range")
				req.MemberID = "made-up"
				return c.Join(ctx, req).Err
			}, errors.UnknownMember},
		}
		// A bubble holds no subtests, so every case reports in its message.
		for _, tc := range cases {
			if err := tc.call(); !stderrors.Is(err, tc.want) {
				t.Errorf("%s: err = %v, want %v", tc.name, err, tc.want)
			}
		}
		// None of it changed the group.
		if d := stateOf(ctx, c, "g"); d.State != Stable || len(d.Members) != 2 {
			t.Errorf("the refused requests left the group %+v", d)
		}
		synctest.Wait()
	})
}

func TestCommittedPositions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, backend := newCoordinator(t, Config{})
		if _, err := backend.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 2}); err != nil {
			t.Fatalf("CreateStream: %v", err)
		}
		_, generation := settle(ctx, t, c, "g", "a")
		orders0, orders7 := domain.PartitionRef{Stream: "orders", Partition: 0}, domain.PartitionRef{Stream: "orders", Partition: 7}
		note := "after the first"

		// A position goes in when its partition is there. The others are
		// refused on their own.
		results := c.Commit(ctx, CommitRequest{Group: "g", MemberID: "a", Generation: generation, Commits: []store.OffsetCommit{
			{Partition: orders0, Offset: 5, Metadata: &note},
			{Partition: orders7, Offset: 1},
			{Partition: domain.PartitionRef{Stream: "missing", Partition: 0}, Offset: 1},
		}})
		if results[0].Err != nil || !stderrors.Is(results[1].Err, errors.UnknownPartition) || !stderrors.Is(results[2].Err, errors.UnknownStream) {
			t.Errorf("the commits came back as %+v", results)
		}
		committed, err := c.FetchOffsets(ctx, "g", []domain.PartitionRef{orders0, {Stream: "orders", Partition: 1}})
		if err != nil || committed[orders0].Offset != 5 || committed[orders0].Metadata == nil || *committed[orders0].Metadata != note {
			t.Errorf("orders-0 is %+v, %v; want offset 5 with its note", committed[orders0], err)
		}
		if c := committed[domain.PartitionRef{Stream: "orders", Partition: 1}]; c.Offset != -1 {
			t.Errorf("orders-1 is %+v, want it uncommitted", c)
		}
		all, err := c.FetchOffsets(ctx, "g", nil)
		if err != nil || len(all) != 1 {
			t.Errorf("the group has %d positions, %v; want one", len(all), err)
		}
		// A group that never committed has none, and that is not an error.
		if none, err := c.FetchOffsets(ctx, "nobody", nil); err != nil || len(none) != 0 {
			t.Errorf("a group that never committed has %d positions, %v", len(none), err)
		}

		// Someone who is not of a group may commit to it while it has no
		// members, and makes it by that.
		simple := c.Commit(ctx, CommitRequest{Group: "plain", Generation: -1, Commits: []store.OffsetCommit{{Partition: orders0, Offset: 9}}})
		if simple[0].Err != nil {
			t.Fatalf("a commit to a group that only keeps positions: %v", simple[0].Err)
		}
		if d := stateOf(ctx, c, "plain"); d.State != Empty {
			t.Errorf("the group is %s, want Empty", d.State)
		}
		synctest.Wait()
	})
}

func TestListAndDescribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, _ := newCoordinator(t, Config{})
		settle(ctx, t, c, "g", "a")
		c.Commit(ctx, CommitRequest{Group: "plain", Generation: -1})

		described := c.Describe(ctx, []string{"g", "missing", "plain"})
		if described[0].State != Stable || described[1].State != Dead || described[2].State != Empty {
			t.Errorf("the groups are described as %+v", described)
		}
		if len(described[0].Members) != 1 || described[0].Members[0].MemberID != "a" || len(described[2].Members) != 0 {
			t.Errorf("the groups are described as %+v", described)
		}
		all, err := c.List(ctx, nil)
		if err != nil || len(all) != 2 {
			t.Errorf("List = %+v, %v; want both groups", all, err)
		}
		empty, err := c.List(ctx, []string{"Empty"})
		if err != nil || len(empty) != 1 || empty[0].Name != "plain" {
			t.Errorf("List of the empty groups = %+v, %v; want plain", empty, err)
		}
		if deleted := c.Delete(ctx, []string{"g", "missing"}); !stderrors.Is(deleted[0].Err, errors.GroupNotEmpty) || !stderrors.Is(deleted[1].Err, errors.UnknownGroup) {
			t.Errorf("Delete = %+v, want GroupNotEmpty and UnknownGroup", deleted)
		}
		synctest.Wait()
	})
}

func TestAGroupIsWhereItWasAfterARestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		c, backend := newCoordinator(t, Config{})
		_, generation := settle(ctx, t, c, "g", "a", "b")

		// A coordinator that starts over the same backend finds the group
		// settled, with everyone's assignment.
		restarted, err := New(Config{}, backend, backend)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		d := restarted.Describe(ctx, []string{"g"})[0]
		if d.State != Stable || len(d.Members) != 2 || string(d.Members[0].Assignment) != "assigned-a" || string(d.Members[1].Assignment) != "assigned-b" {
			t.Errorf("after the restart the group is %+v", d)
		}
		// The members have a whole session from the restart, and go on.
		if err := restarted.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "a", Generation: generation}); err != nil {
			t.Errorf("a heartbeat after the restart: %v", err)
		}
		time.Sleep(session - time.Second)
		if err := restarted.Heartbeat(ctx, HeartbeatRequest{Group: "g", MemberID: "a", Generation: generation}); err != nil {
			t.Errorf("a heartbeat a session later: %v", err)
		}
		synctest.Wait()
	})
}

func TestAJoinEndsWhenTheContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		c, _ := newCoordinator(t, Config{})
		answer := joining(ctx, c, joinOf("g", "a", "range"))
		time.Sleep(time.Second)
		start := time.Now()
		cancel()
		r := <-answer
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("the join ended %v after the context did", elapsed)
		}
		if !stderrors.Is(r.Err, context.Canceled) {
			t.Errorf("the join came back as %+v, want the context's error", r)
		}
		// The member is none the less in the group, where the round goes
		// on without the request.
		time.Sleep(initialGap)
		synctest.Wait()
	})
}

func TestNewTakesDefaultsAndRefusesNonsense(t *testing.T) {
	backend := mem.New()
	if c, err := New(Config{}, backend, backend); err != nil || withoutLogger(c.Config()) != withoutLogger(DefaultConfig()) {
		t.Errorf("New with no config = %v, %+v", err, c)
	}
	for name, cfg := range map[string]Config{
		"a negative delay":     {InitialRebalanceDelay: -1},
		"limits the wrong way": {MinSessionTimeout: time.Minute, MaxSessionTimeout: time.Second},
		"a negative limit":     {MaxSessionTimeout: -1},
		"a negative note size": {MaxOffsetMetadata: -1},
	} {
		if _, err := New(cfg, backend, backend); err == nil {
			t.Errorf("New did not refuse a config with %s", name)
		}
	}
	if _, err := New(Config{}, nil, backend); err == nil {
		t.Error("New without a group store did not fail")
	}
}

// withoutLogger returns the config without its logger, which does not
// compare.
func withoutLogger(c Config) Config {
	c.Logger = nil
	return c
}

// TestCloseReleasesHeldRequests has Close answer a join that is waiting for
// other members, and stop the group's timer so that nothing is written to a
// backend the broker is closing.
func TestCloseReleasesHeldRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, backend := newCoordinator(t, Config{})
		ctx := context.Background()

		// A member joins a group with nobody else in it, which holds
		// the request for the initial delay.
		answer := joining(ctx, c, joinOf("g", "a", "p"))
		synctest.Wait()
		select {
		case got := <-answer:
			t.Fatalf("the join was answered before Close: %+v", got)
		default:
		}

		c.Close()
		synctest.Wait()

		got := <-answer
		if !stderrors.Is(got.Err, errors.Unavailable) {
			t.Errorf("after Close the held join answered %v, want unavailable", got.Err)
		}
		// The group is forgotten, so nothing holds the state Close left.
		c.mu.Lock()
		left := len(c.byName)
		c.mu.Unlock()
		if left != 0 {
			t.Errorf("after Close %d groups are still held", left)
		}
		// A request after Close finds the group where the backend kept
		// it, which is what a restart does: Close loses nothing.
		if _, err := c.load(ctx, "g", false); err != nil {
			t.Errorf("a group Close forgot is not read back from the backend: %v", err)
		}
		// Close is safe more than once.
		c.Close()
		_ = backend
	})
}

// TestCloseStopsTheTimer has Close stop a group's timer, so that a session
// ending after Close writes nothing.
func TestCloseStopsTheTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, backend := newCoordinator(t, Config{})
		ctx := context.Background()

		// Two members settle a group, which then has a session timer.
		a := joining(ctx, c, joinOf("g", "a", "p"))
		b := joining(ctx, c, joinOf("g", "b", "p"))
		synctest.Wait()
		<-a
		<-b
		time.Sleep(initialGap)
		synctest.Wait()

		c.Close()
		c.mu.Lock()
		groups := len(c.byName)
		c.mu.Unlock()
		if groups != 0 {
			t.Errorf("after Close %d groups are still held", groups)
		}

		// Past every session: nothing looks at the group, so the
		// backend's record of it is as it was.
		before, err := backend.GetGroup(ctx, "g")
		if err != nil {
			t.Fatalf("GetGroup: %v", err)
		}
		time.Sleep(2 * session)
		synctest.Wait()
		after, err := backend.GetGroup(ctx, "g")
		if err != nil {
			t.Fatalf("GetGroup after the sessions ended: %v", err)
		}
		if after.Version != before.Version {
			t.Errorf("a timer wrote to the group after Close: version %d, want %d", after.Version, before.Version)
		}
	})
}

// TestEmptyGroupIsForgotten has a group that has been empty for longer than
// the config keeps one be forgotten, so that abandoned groups do not pile up.
func TestEmptyGroupIsForgotten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, backend := newCoordinator(t, Config{EmptyGroupTTL: time.Hour})
		ctx := context.Background()

		// A member joins and leaves, which leaves an empty group.
		joined := c.Join(ctx, joinOf("g", "a", "p"))
		if joined.Err != nil {
			t.Fatalf("Join: %v", joined.Err)
		}
		if left := c.Leave(ctx, LeaveRequest{Group: "g", Members: []LeavingMember{{MemberID: "a"}}}); left[0].Err != nil {
			t.Fatalf("Leave: %v", left[0].Err)
		}
		if _, err := backend.GetGroup(ctx, "g"); err != nil {
			t.Fatalf("the group was not left behind: %v", err)
		}

		// Not yet: the group is kept until its time is up. A look is
		// made with the group locked, as every caller of it does.
		g := c.loaded("g")
		g.mu.Lock()
		c.look(ctx, g, time.Now())
		g.mu.Unlock()
		if _, err := backend.GetGroup(ctx, "g"); err != nil {
			t.Fatalf("the group was forgotten before its time: %v", err)
		}

		// Its time up, the timer the look set has the group forgotten
		// without anyone asking after it.
		time.Sleep(time.Hour + time.Minute)
		synctest.Wait()
		if _, err := backend.GetGroup(ctx, "g"); !stderrors.Is(err, errors.UnknownGroup) {
			t.Errorf("after its time the group is still there: %v", err)
		}
		if c.held("g") {
			t.Error("the group is still held in memory after it was forgotten")
		}
	})
}

// TestEmptyGroupWithPositionsIsKept has a group that committed something be
// kept when it empties, for as long as the positions are worth finding.
func TestEmptyGroupWithPositionsIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, backend := newCoordinator(t, Config{EmptyGroupTTL: time.Hour})
		ctx := context.Background()

		// A member joins, and the group commits a position.
		if joined := c.Join(ctx, joinOf("g", "a", "p")); joined.Err != nil {
			t.Fatalf("Join: %v", joined.Err)
		}
		// The group is of a generation that has settled, so the commit
		// speaks for it.
		if synced := c.Sync(ctx, SyncRequest{Group: "g", MemberID: "a", Generation: 1}); synced.Err != nil {
			t.Fatalf("Sync: %v", synced.Err)
		}
		create(ctx, t, backend, "orders")
		committed := c.Commit(ctx, CommitRequest{
			Group: "g", MemberID: "a", Generation: 1,
			Commits: []store.OffsetCommit{{Partition: domain.PartitionRef{Stream: "orders", Partition: 0}, Offset: 1}},
		})
		if committed[0].Err != nil {
			t.Fatalf("Commit: %v", committed[0].Err)
		}
		if left := c.Leave(ctx, LeaveRequest{Group: "g", Members: []LeavingMember{{MemberID: "a"}}}); left[0].Err != nil {
			t.Fatalf("Leave: %v", left[0].Err)
		}

		time.Sleep(time.Hour + time.Minute)
		synctest.Wait()
		if _, err := backend.GetGroup(ctx, "g"); err != nil {
			t.Errorf("a group with a committed position was forgotten: %v", err)
		}
	})
}

// TestEmptyGroupKeptForGood has a negative TTL keep an empty group for good.
func TestEmptyGroupKeptForGood(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, backend := newCoordinator(t, Config{EmptyGroupTTL: -1})
		ctx := context.Background()

		if joined := c.Join(ctx, joinOf("g", "a", "p")); joined.Err != nil {
			t.Fatalf("Join: %v", joined.Err)
		}
		if left := c.Leave(ctx, LeaveRequest{Group: "g", Members: []LeavingMember{{MemberID: "a"}}}); left[0].Err != nil {
			t.Fatalf("Leave: %v", left[0].Err)
		}

		time.Sleep(100 * 24 * time.Hour)
		synctest.Wait()
		if _, err := backend.GetGroup(ctx, "g"); err != nil {
			t.Errorf("with a negative TTL the group was forgotten: %v", err)
		}
	})
}

// loaded is the group as the coordinator holds it, failing the test when it
// does not.
func (c *Coordinator) loaded(name string) *group {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.byName[name]
	if !ok {
		panic("coordinator: no group " + name + " is held")
	}
	return g
}

// held says whether the coordinator holds the group in memory.
func (c *Coordinator) held(name string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.byName[name]
	return ok
}

// create makes a stream on the backend for a test's commits.
func create(ctx context.Context, t *testing.T, backend *mem.Backend, name string) {
	t.Helper()
	if _, err := backend.CreateStream(ctx, domain.NewStream{Name: name, Partitions: 1}); err != nil {
		t.Fatalf("CreateStream: %v", err)
	}
}
