package kafka

import "github.com/twmb/franz-go/pkg/kmsg"

// describeGroups describes consumer groups, in the order asked. A group that
// does not exist is described as Dead, which is an answer and not an error.
//
// What the members subscribe to, and what they were assigned, is told only of
// a group that has settled: in a round, the subscriptions are being gathered
// and no assignment is settled.
func (s *Server) describeGroups(r *request, q *kmsg.DescribeGroupsRequest) (*kmsg.DescribeGroupsResponse, error) {
	resp := kmsg.NewDescribeGroupsResponse()
	for _, d := range s.engine.Coordinator().Describe(r.ctx, q.Groups) {
		out := defaults(&kmsg.DescribeGroupsResponseGroup{
			Group:        d.Group,
			State:        string(d.State),
			ProtocolType: d.ProtocolType,
			Protocol:     d.ProtocolName,
		})
		for _, m := range d.Members {
			out.Members = append(out.Members, kmsg.DescribeGroupsResponseGroupMember{
				MemberID:         m.MemberID,
				InstanceID:       text(m.InstanceID),
				ClientID:         m.ClientID,
				ClientHost:       m.ClientHost,
				ProtocolMetadata: m.Metadata,
				MemberAssignment: m.Assignment,
			})
		}
		resp.Groups = append(resp.Groups, *out)
	}
	return &resp, nil
}

// listGroups lists consumer groups, or only those in the states asked for.
// Every group is of the classic kind: the next generation of them (KIP-848)
// is not kept.
func (s *Server) listGroups(r *request, q *kmsg.ListGroupsRequest) (*kmsg.ListGroupsResponse, error) {
	resp := kmsg.NewListGroupsResponse()
	groups, err := s.engine.Coordinator().List(r.ctx, q.StatesFilter)
	resp.ErrorCode = int16(codeOf(err))
	for _, g := range groups {
		resp.Groups = append(resp.Groups, kmsg.ListGroupsResponseGroup{
			Group:        g.Name,
			ProtocolType: g.ProtocolType,
			GroupState:   g.State,
		})
	}
	return &resp, nil
}

// deleteGroups deletes consumer groups that have no members, each on its
// own.
func (s *Server) deleteGroups(r *request, q *kmsg.DeleteGroupsRequest) (*kmsg.DeleteGroupsResponse, error) {
	resp := kmsg.NewDeleteGroupsResponse()
	for _, d := range s.engine.Coordinator().Delete(r.ctx, q.Groups) {
		out := kmsg.DeleteGroupsResponseGroup{Group: d.Group}
		if d.Err != nil {
			out.ErrorCode = int16(codeOf(d.Err))
			why := d.Err.Error()
			out.ErrorMessage = &why
		}
		resp.Groups = append(resp.Groups, out)
	}
	return &resp, nil
}

// listPartitionReassignments tells of the partitions being reassigned, of
// which there are none: the cluster has the one broker, and a partition
// never moves. The topics asked for are named back, as the answer's shape
// has it.
func (s *Server) listPartitionReassignments(r *request, q *kmsg.ListPartitionReassignmentsRequest) (*kmsg.ListPartitionReassignmentsResponse, error) {
	resp := kmsg.NewListPartitionReassignmentsResponse()
	for _, t := range q.Topics {
		resp.Topics = append(resp.Topics, kmsg.ListPartitionReassignmentsResponseTopic{Topic: t.Topic})
	}
	return &resp, nil
}
