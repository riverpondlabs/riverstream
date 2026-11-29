package kafka

import (
	"time"

	"github.com/riverpondlabs/riverstream/engine/coordinator"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// coordinatorGroup is a FindCoordinator's type of what is coordinated: a
// consumer group. A transaction is 1, and has no coordinator here.
const coordinatorGroup int8 = 0

// findCoordinator tells a client which node coordinates a group, which is
// the one node there is.
func (s *Server) findCoordinator(r *request, q *kmsg.FindCoordinatorRequest) (*kmsg.FindCoordinatorResponse, error) {
	resp := kmsg.NewFindCoordinatorResponse()
	if q.CoordinatorType != coordinatorGroup {
		resp.ErrorCode = int16(errCoordinatorNotAvailable)
		why := "the broker coordinates consumer groups alone"
		resp.ErrorMessage = &why
		return &resp, nil
	}
	host, port := r.listener()
	resp.NodeID, resp.Host, resp.Port = s.cfg.NodeID, host, port
	return &resp, nil
}

// joinGroup has a member join a group, and waits until the group has
// gathered everyone for a generation. The member comes back in that
// generation, and, if it leads it, with what every member subscribes to.
//
// A member new to the broker may be given an id and told to come back with
// it, from version 4 of the protocol, which lets a member say so. The
// answer then has the id and MEMBER_ID_REQUIRED, and no generation.
func (s *Server) joinGroup(r *request, q *kmsg.JoinGroupRequest) (*kmsg.JoinGroupResponse, error) {
	// Version 0 has no rebalance timeout of its own: a member is given the
	// session's to come back in.
	rebalance := q.RebalanceTimeoutMillis
	if q.Version == 0 {
		rebalance = q.SessionTimeoutMillis
	}
	req := coordinator.JoinRequest{
		Group:                 q.Group,
		MemberID:              q.MemberID,
		InstanceID:            textOf(q.InstanceID),
		KnownMemberIDRequired: q.Version >= 4,
		ProtocolType:          q.ProtocolType,
		SessionTimeout:        millis(q.SessionTimeoutMillis),
		RebalanceTimeout:      millis(rebalance),
		ClientID:              r.ClientID(),
		ClientHost:            r.ClientHost(),
	}
	for _, p := range q.Protocols {
		req.Protocols = append(req.Protocols, coordinator.Protocol{Name: p.Name, Metadata: p.Metadata})
	}

	joined := s.engine.Coordinator().Join(r.ctx, req)
	resp := kmsg.NewJoinGroupResponse()
	resp.MemberID = joined.MemberID
	if joined.Err != nil {
		// The rest of the answer tells of a generation the member is
		// not in.
		resp.ErrorCode = int16(codeOf(joined.Err))
		return &resp, nil //nolint:nilerr // the error is the answer's code
	}
	protocolType, protocol := joined.ProtocolType, joined.ProtocolName
	resp.Generation, resp.LeaderID = joined.Generation, joined.Leader
	resp.ProtocolType, resp.Protocol = &protocolType, &protocol
	for _, m := range joined.Members {
		resp.Members = append(resp.Members, kmsg.JoinGroupResponseMember{
			MemberID:         m.MemberID,
			InstanceID:       text(m.InstanceID),
			ProtocolMetadata: m.Metadata,
		})
	}
	return &resp, nil
}

// syncGroup takes the leader's assignments for a generation, and gives a
// member its own once they are in.
func (s *Server) syncGroup(r *request, q *kmsg.SyncGroupRequest) (*kmsg.SyncGroupResponse, error) {
	req := coordinator.SyncRequest{
		Group:      q.Group,
		MemberID:   q.MemberID,
		InstanceID: textOf(q.InstanceID),
		Generation: q.Generation,
	}
	for _, a := range q.GroupAssignment {
		req.Assignments = append(req.Assignments, coordinator.Assignment{MemberID: a.MemberID, Bytes: a.MemberAssignment})
	}

	synced := s.engine.Coordinator().Sync(r.ctx, req)
	resp := kmsg.NewSyncGroupResponse()
	if synced.Err != nil {
		resp.ErrorCode = int16(codeOf(synced.Err))
		return &resp, nil //nolint:nilerr // the error is the answer's code
	}
	protocolType, protocol := synced.ProtocolType, synced.ProtocolName
	resp.ProtocolType, resp.Protocol = &protocolType, &protocol
	resp.MemberAssignment = synced.Assignment
	return &resp, nil
}

// heartbeat records that a member is still in its group.
func (s *Server) heartbeat(r *request, q *kmsg.HeartbeatRequest) (*kmsg.HeartbeatResponse, error) {
	err := s.engine.Coordinator().Heartbeat(r.ctx, coordinator.HeartbeatRequest{
		Group:      q.Group,
		MemberID:   q.MemberID,
		InstanceID: textOf(q.InstanceID),
		Generation: q.Generation,
	})
	return &kmsg.HeartbeatResponse{ErrorCode: int16(codeOf(err))}, nil
}

// leaveGroup has members leave a group. Up to version 2 one member leaves,
// named in the request alone, and the answer is its error. After that, as
// many leave as are named, each with its own error.
func (s *Server) leaveGroup(r *request, q *kmsg.LeaveGroupRequest) (*kmsg.LeaveGroupResponse, error) {
	req := coordinator.LeaveRequest{Group: q.Group}
	if q.Version <= 2 {
		req.Members = []coordinator.LeavingMember{{MemberID: q.MemberID}}
	} else {
		for _, m := range q.Members {
			req.Members = append(req.Members, coordinator.LeavingMember{MemberID: m.MemberID, InstanceID: textOf(m.InstanceID)})
		}
	}

	left := s.engine.Coordinator().Leave(r.ctx, req)
	resp := kmsg.NewLeaveGroupResponse()
	if q.Version <= 2 {
		resp.ErrorCode = int16(codeOf(left[0].Err))
		return &resp, nil
	}
	for _, l := range left {
		resp.Members = append(resp.Members, kmsg.LeaveGroupResponseMember{
			MemberID:   l.MemberID,
			InstanceID: text(l.InstanceID),
			ErrorCode:  int16(codeOf(l.Err)),
		})
	}
	return &resp, nil
}

// millis is a number of milliseconds as a duration.
func millis(n int32) time.Duration {
	return time.Duration(n) * time.Millisecond
}

// textOf is what a nullable string says, which is nothing for null.
func textOf(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// text is a string as a nullable one, which is null when it is empty.
func text(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
