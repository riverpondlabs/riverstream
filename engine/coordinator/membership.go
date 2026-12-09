package coordinator

import (
	"bytes"
	"context"
	stderrors "errors"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
)

// Member is a member of a group as a join hands it to the leader: its id,
// and its data for the group's protocol.
type Member struct {
	MemberID   string
	InstanceID string
	Metadata   []byte
}

// Assignment is what a leader gives a member: the member's id, and the
// assignment as the leader wrote it.
type Assignment struct {
	MemberID string
	Bytes    []byte
}

// JoinRequest is a member asking to join a group.
type JoinRequest struct {
	// Group is the group's name. A group that does not exist is made by
	// the first member to join it.
	Group string
	// MemberID is the member's id in the group. It is empty for a member
	// that has not been given one.
	MemberID string
	// InstanceID names a static member, which keeps its place in the group
	// across restarts. It is empty for a dynamic member.
	InstanceID string
	// KnownMemberIDRequired says the caller's protocol lets a new member
	// be told to come back with the id it is given, which gives a
	// restarting member time to be back before the group settles. An older
	// protocol cannot, so a new member is taken in at once.
	KnownMemberIDRequired bool
	// ProtocolType is the kind of group, such as "consumer". A member of
	// another kind is refused.
	ProtocolType string
	// Protocols are the member's protocols, in the order it prefers them.
	// There has to be one.
	Protocols []Protocol
	// SessionTimeout is how long the coordinator may go without hearing
	// from the member before it leaves the group. It has to be within the
	// coordinator's limits.
	SessionTimeout time.Duration
	// RebalanceTimeout is how long the member gives a rebalance to have it
	// back in the group.
	RebalanceTimeout time.Duration
	// ClientID and ClientHost say where the member comes from. They are
	// shown in a description of the group, and give a member its id.
	ClientID   string
	ClientHost string
}

// JoinResult is the answer to a join.
type JoinResult struct {
	// MemberID is the member's id in the group: the one it came with, or
	// the one made for it.
	MemberID string
	// Generation is the generation the join made, which the member is to
	// sync in.
	Generation int32
	// ProtocolType is the group's kind, and ProtocolName the protocol the
	// leader chose for the generation.
	ProtocolType string
	ProtocolName string
	// Leader is the member that assigns the partitions for the generation.
	Leader string
	// Members is every member's data for the protocol. It is given to the
	// leader alone, the only one that needs it to assign.
	Members []Member
	// Err is why the member did not join.
	Err error
}

// Join has a member join a group. It waits until the group has gathered
// everyone and opened a generation for them, which the member is then in,
// and tells the member whether it is the generation's leader.
//
// A new member may be given an id and told to come back with it, with
// errors.MemberIDRequired, when the request says its protocol allows that.
func (c *Coordinator) Join(ctx context.Context, req JoinRequest) JoinResult {
	g, err := c.enter(ctx, req.Group, true)
	if err != nil {
		return JoinResult{Err: err}
	}
	defer g.mu.Unlock()
	now := time.Now()
	c.look(ctx, g, now)

	switch {
	case req.SessionTimeout < c.cfg.MinSessionTimeout || req.SessionTimeout > c.cfg.MaxSessionTimeout:
		return JoinResult{Err: errors.New(errors.InvalidSessionTimeout, "%s, and it must be between %s and %s", req.SessionTimeout, c.cfg.MinSessionTimeout, c.cfg.MaxSessionTimeout)}
	case req.RebalanceTimeout <= 0 || req.RebalanceTimeout > c.cfg.MaxRebalanceTimeout:
		// A rebalance timeout is the client's to ask for, but not to make
		// the broker wait on for days: it is cut to the broker's bound.
		req.RebalanceTimeout = c.cfg.MaxRebalanceTimeout
	case len(req.Protocols) == 0:
		return JoinResult{Err: errors.New(errors.InvalidArgument, "the member brings no protocol")}
	case g.st.ProtocolType != "" && g.st.ProtocolType != req.ProtocolType:
		return JoinResult{Err: errors.New(errors.InconsistentProtocol, "the group runs %q, and the member speaks %q", g.st.ProtocolType, req.ProtocolType)}
	}

	// A static member is the member its instance already is.
	if req.InstanceID != "" {
		known := g.st.memberByInstance(req.InstanceID)
		switch {
		case known == nil:
		case req.MemberID == "" && g.st.State == Stable:
			// It came back after a restart. It keeps its place and
			// its assignment, and the group does not settle again
			// for it.
			known.lastHeartbeat = now
			c.arm(g, now)
			return g.joinResult(known)
		case req.MemberID == "":
			// It came back while the group is settling. It rejoins
			// under the id it had.
			req.MemberID = known.ID
		case req.MemberID != known.ID:
			return JoinResult{Err: errors.New(errors.FencedInstance, "instance %q is member %q, and not member %q", req.InstanceID, known.ID, req.MemberID)}
		}
	}

	given := req.MemberID != ""
	if !given {
		req.MemberID = c.newID(req.ClientID)
		if req.KnownMemberIDRequired && req.InstanceID == "" {
			return c.admit(ctx, g, req, now)
		}
	}

	m := g.st.member(req.MemberID)
	if m == nil {
		// The id is one the group gave, if it is one it is waiting for.
		if given && !g.st.pending(req.MemberID) {
			return JoinResult{Err: errors.New(errors.UnknownMember, "member %q is not of the group", req.MemberID)}
		}
		m = &member{ID: req.MemberID, InstanceID: req.InstanceID}
		g.st.add(m)
	} else if g.st.State == Stable && sameProtocols(m.Protocols, req.Protocols) {
		// A member of a settled group coming back as it was needs no
		// new round: it has its assignment.
		m.takeFrom(req)
		m.lastHeartbeat = now
		c.arm(g, now)
		return g.joinResult(m)
	}

	m.takeFrom(req)
	m.lastHeartbeat = now
	switch g.st.State {
	case Empty:
		g.st.startJoin(now, c.cfg.InitialRebalanceDelay, true)
	case Stable, CompletingRebalance:
		g.st.startJoin(now, 0, false)
	}
	// The member is the first to have taken part in the round, which
	// opening the round reset.
	m.Joined = true
	// A group is of the kind its members speak. It stays that, even once
	// empty, until it is deleted.
	if g.st.ProtocolType == "" {
		g.st.ProtocolType = req.ProtocolType
	}
	delete(g.st.Join.Pending, m.ID)
	g.st.Join.markJoined(m, now, c.cfg.InitialRebalanceDelay)
	if err := c.save(ctx, g); err != nil {
		return JoinResult{Err: err}
	}
	c.look(ctx, g, now)

	if g.st.State != PreparingRebalance {
		// Everyone is in, and the round is over.
		if m := g.st.member(req.MemberID); m != nil {
			return g.joinResult(m)
		}
		return JoinResult{Err: errors.Bare(errors.InconsistentProtocol)}
	}
	// The group is waiting for other members. The request waits with it.
	w := &waiter{member: req.MemberID}
	c.hold(ctx, g, w)
	return w.join
}

// admit gives a new member the id it is to come back with, and holds the
// group's round open until it does or its session runs out. It is called with
// the group locked.
func (c *Coordinator) admit(ctx context.Context, g *group, req JoinRequest, now time.Time) JoinResult {
	switch g.st.State {
	case Empty:
		g.st.startJoin(now, c.cfg.InitialRebalanceDelay, true)
	case Stable, CompletingRebalance:
		g.st.startJoin(now, 0, false)
	}
	// The member has its session to come back in, and the round waits
	// for it that long at least.
	g.st.Join.Pending[req.MemberID] = now.Add(req.SessionTimeout)
	if until := now.Add(req.SessionTimeout); until.After(g.st.Join.Deadline) {
		g.st.Join.Deadline = until
	}
	if err := c.save(ctx, g); err != nil {
		return JoinResult{Err: err}
	}
	c.look(ctx, g, now)
	return JoinResult{MemberID: req.MemberID, Err: errors.Bare(errors.MemberIDRequired)}
}

// takeFrom makes the member over from what the request says of it: where it
// comes from, its timeouts and its protocols.
func (m *member) takeFrom(req JoinRequest) {
	m.ClientID, m.ClientHost = req.ClientID, req.ClientHost
	m.SessionTimeout, m.RebalanceTimeout = req.SessionTimeout, req.RebalanceTimeout
	// The protocols are kept past the request that brought them: their
	// metadata is copied, so that the caller may do what it will with the
	// buffer it came in.
	m.Protocols = make([]Protocol, len(req.Protocols))
	for i, p := range req.Protocols {
		m.Protocols[i] = Protocol{Name: p.Name, Metadata: bytes.Clone(p.Metadata)}
	}
	if req.InstanceID != "" {
		m.InstanceID = req.InstanceID
	}
}

// SyncRequest is a member asking for its assignment in the generation it
// joined.
type SyncRequest struct {
	Group      string
	MemberID   string
	InstanceID string
	Generation int32
	// Assignments is the leader's assignment of every member. The
	// leader's is the only one that is read.
	Assignments []Assignment
}

// SyncResult is the answer to a sync.
type SyncResult struct {
	Generation   int32
	ProtocolType string
	ProtocolName string
	Assignment   []byte
	Err          error
}

// Sync has a member sync: the leader hands in its assignments, and every
// member waits for them and gets its own. It fails with
// errors.RebalanceInProgress when the group is gathering its members again.
func (c *Coordinator) Sync(ctx context.Context, req SyncRequest) SyncResult {
	g, err := c.enter(ctx, req.Group, false)
	if err != nil {
		return SyncResult{Err: noGroup(err)}
	}
	defer g.mu.Unlock()
	now := time.Now()
	c.look(ctx, g, now)

	m := g.st.member(req.MemberID)
	switch {
	case m == nil:
		return SyncResult{Err: errors.New(errors.UnknownMember, "member %q is not of the group", req.MemberID)}
	case req.InstanceID != "" && req.InstanceID != m.InstanceID:
		return SyncResult{Err: errors.New(errors.FencedInstance, "member %q is not instance %q", req.MemberID, req.InstanceID)}
	case req.Generation != g.st.Generation:
		return SyncResult{Err: errors.New(errors.IllegalGeneration, "generation %d, where the group is at %d", req.Generation, g.st.Generation)}
	}
	m.lastHeartbeat = now
	switch g.st.State {
	case Stable:
		// A sync that comes again after the group settled gets the
		// assignment it already has.
		return g.syncResult(m)
	case PreparingRebalance:
		return SyncResult{Err: errors.Bare(errors.RebalanceInProgress)}
	}

	// The group is waiting for its assignments. The leader's sync brings
	// them and settles the group; another's waits for the leader.
	m.Synced = true
	if m.ID == g.st.Leader {
		g.st.assign(req.Assignments)
		g.st.toStable(now)
	}
	if err := c.save(ctx, g); err != nil {
		return SyncResult{Err: err}
	}
	c.look(ctx, g, now)
	if g.st.State == Stable {
		return g.syncResult(m)
	}
	w := &waiter{member: m.ID, syncing: true}
	c.hold(ctx, g, w)
	return w.sync
}

// HeartbeatRequest is a member telling the coordinator that it is still
// there.
type HeartbeatRequest struct {
	Group      string
	MemberID   string
	InstanceID string
	Generation int32
}

// Heartbeat records that a member is still in the group. It fails with
// errors.RebalanceInProgress while the group is gathering its members, which
// tells the member to join again.
func (c *Coordinator) Heartbeat(ctx context.Context, req HeartbeatRequest) error {
	g, err := c.enter(ctx, req.Group, false)
	if err != nil {
		return noGroup(err)
	}
	defer g.mu.Unlock()
	now := time.Now()
	c.look(ctx, g, now)

	m := g.st.member(req.MemberID)
	switch {
	case m == nil:
		return errors.New(errors.UnknownMember, "member %q is not of the group", req.MemberID)
	case req.InstanceID != "" && req.InstanceID != m.InstanceID:
		return errors.New(errors.FencedInstance, "member %q is not instance %q", req.MemberID, req.InstanceID)
	case req.Generation != g.st.Generation:
		return errors.New(errors.IllegalGeneration, "generation %d, where the group is at %d", req.Generation, g.st.Generation)
	}
	m.lastHeartbeat = now
	c.arm(g, now)
	if g.st.State == PreparingRebalance {
		return errors.Bare(errors.RebalanceInProgress)
	}
	return nil
}

// noGroup gives the failure to find a group the answer a member expects. A
// group that is not there has no member, and that is what a member of it is
// told: it is what has it join again, as a group gone is one to rejoin.
func noGroup(err error) error {
	if stderrors.Is(err, errors.UnknownGroup) {
		return errors.Bare(errors.UnknownMember)
	}
	return err
}

// LeavingMember names a member that is leaving a group.
type LeavingMember struct {
	MemberID   string
	InstanceID string
}

// LeaveRequest is members leaving a group.
type LeaveRequest struct {
	Group   string
	Members []LeavingMember
}

// LeaveResult is the answer for one member leaving a group.
type LeaveResult struct {
	MemberID   string
	InstanceID string
	// Err is why the member did not leave the group, such as that it was
	// not in it.
	Err error
}

// Leave has members leave a group. Those left in it gather again.
func (c *Coordinator) Leave(ctx context.Context, req LeaveRequest) []LeaveResult {
	g, err := c.enter(ctx, req.Group, false)
	if err != nil {
		// A member of a group that is not there is one not of it.
		results := make([]LeaveResult, len(req.Members))
		for i, m := range req.Members {
			results[i] = LeaveResult{MemberID: m.MemberID, InstanceID: m.InstanceID, Err: noGroup(err)}
		}
		return results
	}
	defer g.mu.Unlock()
	now := time.Now()
	c.look(ctx, g, now)

	results := make([]LeaveResult, len(req.Members))
	left := false
	for i, leaving := range req.Members {
		result := LeaveResult{MemberID: leaving.MemberID, InstanceID: leaving.InstanceID}
		m := g.st.member(leaving.MemberID)
		switch {
		case m == nil:
			result.Err = errors.New(errors.UnknownMember, "member %q is not of the group", leaving.MemberID)
		case leaving.InstanceID != "" && leaving.InstanceID != m.InstanceID:
			result.Err = errors.New(errors.FencedInstance, "member %q is not instance %q", leaving.MemberID, leaving.InstanceID)
		default:
			g.st.remove(m.ID)
			left = true
		}
		results[i] = result
	}
	if left {
		switch {
		case len(g.st.Members) == 0:
			g.st.toEmpty(now)
		case g.st.State != PreparingRebalance:
			// A settled group, or one waiting for assignments,
			// has to gather again. One already gathering goes on
			// gathering, now without the member.
			g.st.startJoin(now, 0, false)
		}
		if err := c.save(ctx, g); err != nil {
			c.log.Warn("could not write the state of a consumer group after a member left", "group", g.name, "err", err)
			g.dirty = true
		}
		c.look(ctx, g, now)
	}
	return results
}
