package kafka

import "github.com/twmb/franz-go/pkg/kmsg"

// The broker keeps no ACLs, and answers the ACL requests as Kafka does with
// its authorizer switched off: with SECURITY_DISABLED.

// describeACLs is refused: there are no ACLs to describe.
func (s *Server) describeACLs(r *request, q *kmsg.DescribeACLsRequest) (*kmsg.DescribeACLsResponse, error) {
	return &kmsg.DescribeACLsResponse{ErrorCode: int16(errSecurityDisabled)}, nil
}

// createACLs refuses each ACL asked for.
func (s *Server) createACLs(r *request, q *kmsg.CreateACLsRequest) (*kmsg.CreateACLsResponse, error) {
	resp := kmsg.NewCreateACLsResponse()
	for range q.Creations {
		resp.Results = append(resp.Results, kmsg.CreateACLsResponseResult{ErrorCode: int16(errSecurityDisabled)})
	}
	return &resp, nil
}

// deleteACLs refuses each filter asked for.
func (s *Server) deleteACLs(r *request, q *kmsg.DeleteACLsRequest) (*kmsg.DeleteACLsResponse, error) {
	resp := kmsg.NewDeleteACLsResponse()
	for range q.Filters {
		resp.Results = append(resp.Results, kmsg.DeleteACLsResponseResult{ErrorCode: int16(errSecurityDisabled)})
	}
	return &resp, nil
}
