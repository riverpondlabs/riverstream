// Package coordinator runs the consumer groups of a broker: the join, sync,
// heartbeat and leave protocol by which a group of consumers shares the
// partitions of the streams it reads, and the positions the group commits.
//
// The group's leader, a consumer, does the assigning. The coordinator gathers
// every member's subscription, hands it to the leader, and hands the leader's
// assignments back out. It reads none of them.
//
// A group goes through three states as it settles on an assignment. In
// PreparingRebalance it gathers its members' subscriptions. In
// CompletingRebalance it waits for its leader's assignments. In Stable every
// member has its assignment, until a member joins, leaves or stops being
// heard from, which starts a new round. A group with no member is Empty.
//
// The coordinator keeps each group's state in memory and writes every change
// to the backend, so that a restart finds the group where it was. What is
// due to happen as time passes, such as a member's session ending or a
// rebalance running out of time, happens whenever the coordinator next looks
// at the group, and a timer makes it look when the next of them is due,
// whichever comes first. So nothing waits for a timer that is late.
package coordinator

import (
	"bytes"
	"slices"
	"strings"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
)

// groupState is a consumer group's state in the rebalance protocol.
type groupState string

// The states. Dead is not a state a group is in: it is what a group that does
// not exist is called in a description of it.
const (
	Empty               groupState = "Empty"
	PreparingRebalance  groupState = "PreparingRebalance"
	CompletingRebalance groupState = "CompletingRebalance"
	Stable              groupState = "Stable"
	Dead                groupState = "Dead"
)

// Protocol is one of a member's protocols: the name of an assignor, and the
// member's own data for it, such as its subscription. The coordinator hands
// the data to the leader and reads none of it.
type Protocol struct {
	Name     string `json:"name"`
	Metadata []byte `json:"metadata,omitempty"`
}

// member is one consumer of a group.
type member struct {
	// ID is the member's id in the group, which the coordinator gives it.
	ID string `json:"id"`
	// InstanceID names a static member, which keeps its place in the group
	// across restarts. It is empty for a dynamic member.
	InstanceID string `json:"instanceId,omitempty"`
	// ClientID and ClientHost say where the member comes from.
	ClientID   string `json:"clientId,omitempty"`
	ClientHost string `json:"clientHost,omitempty"`
	// SessionTimeout is how long the coordinator goes without hearing from
	// the member before it leaves the group.
	SessionTimeout time.Duration `json:"sessionTimeout"`
	// RebalanceTimeout is how long the member gives a rebalance to have it
	// back in the group, which is how long it may take to rejoin.
	RebalanceTimeout time.Duration `json:"rebalanceTimeout"`
	// Protocols are the member's protocols, in the order it prefers them.
	Protocols []Protocol `json:"protocols"`
	// Assignment is what the leader gave the member for the generation, as
	// the leader wrote it.
	Assignment []byte `json:"assignment,omitempty"`
	// Joined says the member took part in the join phase in progress.
	Joined bool `json:"joined,omitempty"`
	// Synced says the member sent its sync for the sync phase in progress.
	Synced bool `json:"synced,omitempty"`

	// lastHeartbeat is when the member last showed up. The coordinator
	// keeps it to itself: a member gets a whole fresh session after a
	// restart.
	lastHeartbeat time.Time `json:"-"`
}

// joinPhase is a join phase in progress, while the group gathers its members'
// subscriptions.
type joinPhase struct {
	// StartedAt is when the phase began.
	StartedAt time.Time `json:"startedAt"`
	// NotBefore is the earliest the phase may end, once everyone has
	// joined. A group that was empty waits before it first settles, so that
	// members starting together are all taken, and a member that joins
	// during the wait puts the end off again, up to the Deadline.
	NotBefore time.Time `json:"notBefore"`
	// Deadline is when the phase ends whether or not everyone has joined:
	// the longest of the members' rebalance timeouts from the start. A
	// member that has not joined by then leaves the group.
	Deadline time.Time `json:"deadline"`
	// Fresh says the phase began with an empty group, which is when a
	// newcomer puts NotBefore off.
	Fresh bool `json:"fresh,omitempty"`
	// Order lists the members that took part, in the order they joined,
	// which is where a leader comes from.
	Order []string `json:"order"`
	// Pending holds the members that were given an id and have not come
	// back with it yet, with when each gives up. The group has not
	// everyone until they do.
	Pending map[string]time.Time `json:"pending,omitempty"`
}

// syncPhase is a sync phase in progress, while the group waits for its
// leader's assignments.
type syncPhase struct {
	// Deadline is when the phase ends. A member that has not synced by
	// then leaves the group.
	Deadline time.Time `json:"deadline"`
}

// state is a consumer group as the coordinator keeps it, and as the backend
// stores it.
type state struct {
	State        groupState `json:"state"`
	Generation   int32      `json:"generation"`
	ProtocolType string     `json:"protocolType,omitempty"`
	// ProtocolName is the protocol the leader chose for the generation.
	ProtocolName string     `json:"protocolName,omitempty"`
	Leader       string     `json:"leader,omitempty"`
	Members      []*member  `json:"members"`
	Join         *joinPhase `json:"join,omitempty"`
	Sync         *syncPhase `json:"sync,omitempty"`
	// EmptySince is when the group last became empty, which is how long
	// it has to be forgotten if nothing joins it. The zero time is a group
	// that was never settled, or one written before this was kept.
	EmptySince time.Time `json:"emptySince,omitempty"`
}

func (s *state) member(id string) *member {
	for _, m := range s.Members {
		if m.ID == id {
			return m
		}
	}
	return nil
}

// pending says whether the join phase in progress is waiting for the member
// to come back with the id it was given.
func (s *state) pending(id string) bool {
	if s.Join == nil {
		return false
	}
	_, waiting := s.Join.Pending[id]
	return waiting
}

func (s *state) memberByInstance(instanceID string) *member {
	for _, m := range s.Members {
		if m.InstanceID != "" && m.InstanceID == instanceID {
			return m
		}
	}
	return nil
}

// add puts a member in the group, in order of id.
func (s *state) add(m *member) {
	s.Members = append(s.Members, m)
	slices.SortFunc(s.Members, func(a, b *member) int { return strings.Compare(a.ID, b.ID) })
}

// remove takes a member out of the group, and says whether it was in it.
func (s *state) remove(id string) bool {
	before := len(s.Members)
	s.Members = slices.DeleteFunc(s.Members, func(m *member) bool { return m.ID == id })
	return len(s.Members) != before
}

// toEmpty makes the group an empty one. The generation stays as it is: the
// next is still the one after it. now is when it became empty, which is
// kept until something joins it again.
func (s *state) toEmpty(now time.Time) {
	s.State, s.Join, s.Sync = Empty, nil, nil
	s.Leader, s.ProtocolName, s.Members = "", "", nil
	s.EmptySince = now
}

// rebalanceTimeout is the longest of the members' rebalance timeouts.
func (s *state) rebalanceTimeout() time.Duration {
	var longest time.Duration
	for _, m := range s.Members {
		longest = max(longest, m.RebalanceTimeout)
	}
	return longest
}

// allJoined says whether every member took part in the join phase in
// progress and no member is pending.
func (s *state) allJoined() bool {
	if s.Join == nil {
		return true
	}
	if len(s.Join.Pending) > 0 {
		return false
	}
	for _, m := range s.Members {
		if !m.Joined {
			return false
		}
	}
	return true
}

// startJoin begins a join phase: the group gathers its members' subscriptions
// again. initialDelay is how long a group that was empty, which fresh says it
// was, waits before it settles.
func (s *state) startJoin(now time.Time, initialDelay time.Duration, fresh bool) {
	s.State, s.Sync = PreparingRebalance, nil
	// The round has at least the initial delay, or a group with no member yet
	// would find its time up as soon as it began.
	deadline := s.rebalanceTimeout()
	if fresh && deadline < initialDelay {
		deadline = initialDelay
	}
	s.Join = &joinPhase{
		StartedAt: now,
		NotBefore: now,
		Deadline:  now.Add(deadline),
		Fresh:     fresh,
		Pending:   map[string]time.Time{},
	}
	if fresh {
		s.Join.NotBefore = now.Add(initialDelay)
	}
	for _, m := range s.Members {
		m.Joined, m.Synced = false, false
	}
}

// markJoined records that a member took part in the join phase, and gives the
// phase until the member's rebalance timeout to end. A member new to a group
// that is still waiting to settle puts the end off by initialDelay, within
// the time the phase has.
func (j *joinPhase) markJoined(m *member, now time.Time, initialDelay time.Duration) {
	if !slices.Contains(j.Order, m.ID) {
		// The member that opens a fresh round sets its end; one that
		// follows during the wait puts it off.
		if j.Fresh && now.Before(j.NotBefore) && len(j.Order) > 0 {
			if put := j.NotBefore.Add(initialDelay); put.Before(j.Deadline) {
				j.NotBefore = put
			} else {
				j.NotBefore = j.Deadline
			}
		}
		j.Order = append(j.Order, m.ID)
	}
	if until := j.StartedAt.Add(m.RebalanceTimeout); until.After(j.Deadline) {
		j.Deadline = until
	}
}

// completeJoin ends the join phase: it picks the leader and the protocol,
// and opens a new generation for the group to sync in. It fails with
// errors.InconsistentProtocol, and empties the group, when the members have no
// protocol in common.
func (s *state) completeJoin(now time.Time) error {
	join := s.Join
	s.Join = nil
	if len(s.Members) == 0 {
		s.toEmpty(now)
		return nil
	}
	common := s.commonProtocols()
	if len(common) == 0 {
		s.toEmpty(now)
		return errors.Bare(errors.InconsistentProtocol)
	}
	// The leader stays if it is still of the group. Otherwise it is the
	// first to have joined, and failing that the first by id.
	leader := s.Leader
	if s.member(leader) == nil {
		leader = ""
		for _, id := range join.Order {
			if s.member(id) != nil {
				leader = id
				break
			}
		}
		if leader == "" {
			leader = s.Members[0].ID
		}
	}
	// The protocol is the leader's first that every member has.
	var chosen string
	for _, p := range s.member(leader).Protocols {
		if slices.Contains(common, p.Name) {
			chosen = p.Name
			break
		}
	}
	s.Leader, s.ProtocolName = leader, chosen
	s.Generation++
	for _, m := range s.Members {
		m.Joined, m.Synced, m.Assignment = false, false, nil
	}
	// A round may have taken longer than a session.
	s.freshSessions(now)
	s.State = CompletingRebalance
	s.Sync = &syncPhase{Deadline: now.Add(s.rebalanceTimeout())}
	return nil
}

// commonProtocols returns the protocols every member has, in the first
// member's order of preference.
func (s *state) commonProtocols() []string {
	var common []string
	for i, m := range s.Members {
		var names []string
		for _, p := range m.Protocols {
			names = append(names, p.Name)
		}
		if i == 0 {
			common = names
			continue
		}
		common = slices.DeleteFunc(common, func(name string) bool { return !slices.Contains(names, name) })
	}
	return common
}

// subscriptions is every member's data for the group's protocol, which is
// what the leader needs to assign.
func (s *state) subscriptions() []Member {
	var out []Member
	for _, m := range s.Members {
		for _, p := range m.Protocols {
			if p.Name == s.ProtocolName {
				out = append(out, Member{MemberID: m.ID, InstanceID: m.InstanceID, Metadata: p.Metadata})
				break
			}
		}
	}
	return out
}

// assign hands the leader's assignments to the members it names. A member it
// does not name, or does not know, gets nothing.
func (s *state) assign(assignments []Assignment) {
	given := make(map[string][]byte, len(assignments))
	for _, a := range assignments {
		if s.member(a.MemberID) != nil {
			// The assignment is kept past the request that brought
			// it, as the member's own.
			given[a.MemberID] = bytes.Clone(a.Bytes)
		}
	}
	for _, m := range s.Members {
		m.Assignment = given[m.ID]
	}
}

// freshSessions has every member start a whole session at now. A member may
// have been kept past its session by the answer it was waiting for: once that
// is behind it, it has its session to come back in with the next thing asked
// of it, rather than being found expired the moment the group looks at it.
func (s *state) freshSessions(now time.Time) {
	for _, m := range s.Members {
		m.lastHeartbeat = now
	}
}

// toStable ends a sync phase: every member has its assignment. now is when it
// ended, which is when every member's session starts: the phase may have taken
// longer than one.
func (s *state) toStable(now time.Time) {
	s.State, s.Sync = Stable, nil
	s.freshSessions(now)
}

// sameProtocols reports whether two protocol lists say the same.
func sameProtocols(a, b []Protocol) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Name != b[i].Name || !bytes.Equal(a[i].Metadata, b[i].Metadata) {
			return false
		}
	}
	return true
}

// settled is what a settle found due in a group.
type settled struct {
	// changed says the group's state is not what it was.
	changed bool
	// failed is set when a join phase ended because the members share no
	// protocol. The members that were joining are told so.
	failed error
}

// settle does what is due in the group by now.
func (s *state) settle(now time.Time) settled {
	switch s.State {
	case Empty:
		return settled{}
	case PreparingRebalance:
		return s.settleJoin(now)
	default:
		return s.settleSessions(now)
	}
}

// settleJoin forgets a pending member that gave up, takes a member whose
// session ended before it rejoined out of the group, and ends the join phase
// once everyone has joined and the wait is over, or when time runs out for the
// rest.
func (s *state) settleJoin(now time.Time) settled {
	join := s.Join
	outcome := settled{}
	for id, until := range join.Pending {
		if !now.Before(until) {
			delete(join.Pending, id)
			outcome.changed = true
		}
	}
	// A member that has not sent its join this round leaves when its session
	// ends, as it would from a settled group. Until now it was kept to the
	// rebalance timeout, which had everyone who did join wait that long for a
	// member that was not coming: longer than a client waits for its own
	// join, which then gave up, and left behind it a member that never
	// synced.
	if s.expire(now) {
		outcome.changed = true
	}
	switch {
	case s.allJoined() && !now.Before(join.NotBefore):
	case !s.allJoined() && !now.Before(join.Deadline):
		// Time is up. A member that did not rejoin leaves the group.
		s.Members = slices.DeleteFunc(s.Members, func(m *member) bool { return !m.Joined })
	default:
		return outcome
	}
	// The phase is over. It may have ended with the members sharing no
	// protocol, which leaves the group empty.
	outcome.changed, outcome.failed = true, s.completeJoin(now)
	return outcome
}

// settleSessions ends a sync phase that has run out of time, and takes out of
// the group the members that are not heard from, which starts a new round. In
// a sync phase a member that has not brought its sync leaves at the deadline,
// and sooner once its session has ended.
func (s *state) settleSessions(now time.Time) settled {
	switch {
	case s.Sync != nil && !now.Before(s.Sync.Deadline):
		// A member that did not sync leaves the group.
		s.Members = slices.DeleteFunc(s.Members, func(m *member) bool { return !m.Synced })
	case !s.expire(now):
		return settled{}
	}
	if len(s.Members) == 0 {
		s.toEmpty(now)
		return settled{changed: true}
	}
	// Whoever is left gathers again, each with a whole session to do it in.
	s.freshSessions(now)
	s.startJoin(now, 0, false)
	return settled{changed: true}
}

// expire takes out of the group the members that are not heard from, and says
// whether any left.
func (s *state) expire(now time.Time) bool {
	before := len(s.Members)
	s.Members = slices.DeleteFunc(s.Members, func(m *member) bool { return !s.heardFrom(m, now) })
	return len(s.Members) != before
}

// heardFrom says whether a member is still of the group at now, as Kafka's
// hasSatisfiedHeartbeat has it: a member waiting for the answer to the request
// of the phase in hand is, whatever its heartbeats, since it is there by that
// very request. Any other is while its session lasts.
func (s *state) heardFrom(m *member, now time.Time) bool {
	return s.awaiting(m) || now.Before(m.lastHeartbeat.Add(m.SessionTimeout))
}

// awaiting says whether the member is waiting for the answer to the request of
// the phase the group is in: its join in a join phase, and its sync in a sync
// phase. No member is in a settled group.
func (s *state) awaiting(m *member) bool {
	switch s.State {
	case PreparingRebalance:
		return m.Joined
	case CompletingRebalance:
		return m.Synced
	}
	return false
}

// nextDeadline is when something is next due to happen in the group, if
// anything is due after now. emptyTTL is how long an empty group is kept,
// which is when the next thing is due in one.
func (s *state) nextDeadline(now time.Time, emptyTTL time.Duration) (time.Time, bool) {
	var next *time.Time
	earliest := func(at time.Time) {
		if next == nil || at.Before(*next) {
			next = &at
		}
	}
	switch s.State {
	case Empty:
		// An empty group has its own end to be told of, so that the
		// coordinator looks at it when it is due to be forgotten.
		if emptyTTL >= 0 && !s.EmptySince.IsZero() {
			earliest(s.EmptySince.Add(emptyTTL))
		}
	case PreparingRebalance:
		if s.allJoined() {
			earliest(s.Join.NotBefore)
		}
		earliest(s.Join.Deadline)
		for _, until := range s.Join.Pending {
			earliest(until)
		}
	case CompletingRebalance:
		earliest(s.Sync.Deadline)
	}
	// A member's session ends, unless it is waiting for its answer.
	for _, m := range s.Members {
		if !s.awaiting(m) {
			earliest(m.lastHeartbeat.Add(m.SessionTimeout))
		}
	}
	if next == nil || !next.After(now) {
		return time.Time{}, false
	}
	return *next, true
}
