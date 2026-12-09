package kafka

import (
	"fmt"
	"slices"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// handler serves one kind of request. It is given the request, read into its
// type and set to its version, and returns the answer at the same version: a
// kmsg.Response, or a *streamed, an answer written as it is had. An error
// says the request could not be answered at all: the connection is closed,
// since the client is waiting for an answer it will not get. What a request
// asked for that cannot be done is in the answer, as an error code.
type handler func(r *request, req kmsg.Request) (any, error)

// handle makes a handler out of a function typed to its request, so that a
// handler is written in terms of what it reads. The answer is stamped with
// the request's version, which is the one it is written in.
func handle[Q kmsg.Request, P kmsg.Response](fn func(r *request, q Q) (P, error)) handler {
	return func(r *request, req kmsg.Request) (any, error) {
		q, ok := req.(Q)
		if !ok {
			return nil, fmt.Errorf("kafka: a %s request came as %T", kmsg.NameForKey(req.Key()), req)
		}
		resp, err := fn(r, q)
		if err != nil {
			return nil, err
		}
		resp.SetVersion(req.GetVersion())
		return resp, nil
	}
}

// stream makes a handler out of a function typed to its request whose answer
// is written as it is had, rather than had whole before it is written.
func stream[Q kmsg.Request](fn func(r *request, q Q) (*streamed, error)) handler {
	return func(r *request, req kmsg.Request) (any, error) {
		q, ok := req.(Q)
		if !ok {
			return nil, fmt.Errorf("kafka: a %s request came as %T", kmsg.NameForKey(req.Key()), req)
		}
		return fn(r, q)
	}
}

// route is one kind of request the broker answers.
type route struct {
	key kmsg.Key
	// min and max are the versions answered.
	min, max int16
	// flexible is the first version written the flexible way (KIP-482).
	flexible int16
	// newRequest makes an empty request to read one into.
	newRequest func() kmsg.Request
	handle     handler
}

// versionOK says whether the route answers the version.
func (rt *route) versionOK(version int16) bool {
	return version >= rt.min && version <= rt.max
}

// isFlexible says whether the header and the body of the version are written
// the flexible way. A version beyond what the route answers is taken after
// its latest, which is how Kafka reads a request of a version it does not
// know.
func (rt *route) isFlexible(version int16) bool {
	return min(version, rt.max) >= rt.flexible
}

// add registers a route, answered from the first version to the last. Every
// version is probed for how it is written.
func (s *Server) add(key kmsg.Key, first, last int16, newRequest func() kmsg.Request, h handler) {
	if _, dup := s.routes[key]; dup {
		panic("kafka: two routes for " + kmsg.NameForKey(int16(key)))
	}
	rt := &route{key: key, min: first, max: last, flexible: last + 1, newRequest: newRequest, handle: h}
	for v := last; v >= first; v-- {
		q := newRequest()
		q.SetVersion(v)
		if !q.IsFlexible() {
			break
		}
		rt.flexible = v
	}
	s.routes[key] = rt
}

// addLatest registers a route answered from the first version to the latest
// kmsg knows.
func (s *Server) addLatest(key kmsg.Key, first int16, newRequest func() kmsg.Request, h handler) {
	s.add(key, first, newRequest().MaxVersion(), newRequest, h)
}

// apiVersions is the ApiVersions answer: every route's key and the versions
// it answers, by key.
func (s *Server) apiVersions() []kmsg.ApiVersionsResponseApiKey {
	keys := make([]kmsg.Key, 0, len(s.routes))
	for key := range s.routes {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	out := make([]kmsg.ApiVersionsResponseApiKey, 0, len(keys))
	for _, key := range keys {
		rt := s.routes[key]
		out = append(out, kmsg.ApiVersionsResponseApiKey{ApiKey: int16(key), MinVersion: rt.min, MaxVersion: rt.max})
	}
	return out
}

// buildRoutes registers every request the broker answers.
//
// The versions are Kafka's, and what is answered is most of what Kafka 3.9
// answers: enough that a client finds everything it looks for. What is
// left out is marked so, with why.
//
// Produce and Fetch are answered from the minimums the config names, and
// default to the oldest versions there are: the Produce versions before 3
// and the Fetch versions before 4 carry the message sets the log kept
// before batches, which a producer's are turned into and a consumer's are
// written back as. A producer may not name a topic by its id, which came
// with version 13, and a fetch may not either: neither is answered past
// version 12. Nor is a batched FindCoordinator, or a commit that names
// topics by id. Transactions, the next generation of consumer groups
// (KIP-848), and ACLs are not kept: the ACL APIs are answered with
// SECURITY_DISABLED, and the others are not answered at all.
func (s *Server) buildRoutes() {
	// Handshake.
	s.add(kmsg.ApiVersions, 0, 4, func() kmsg.Request { return &kmsg.ApiVersionsRequest{} }, handle(s.apiVersionsRequest))
	s.addLatest(kmsg.SASLHandshake, 0, func() kmsg.Request { return &kmsg.SASLHandshakeRequest{} }, handle(s.saslHandshake))
	s.addLatest(kmsg.SASLAuthenticate, 0, func() kmsg.Request { return &kmsg.SASLAuthenticateRequest{} }, handle(s.saslAuthenticate))

	// What is in the cluster.
	s.add(kmsg.Metadata, 0, 12, func() kmsg.Request { return &kmsg.MetadataRequest{} }, handle(s.metadata))
	s.addLatest(kmsg.DescribeCluster, 0, func() kmsg.Request { return &kmsg.DescribeClusterRequest{} }, handle(s.describeCluster))
	s.addLatest(kmsg.DescribeTopicPartitions, 0, func() kmsg.Request { return &kmsg.DescribeTopicPartitionsRequest{} }, handle(s.describeTopicPartitions))
	// As Kafka 3.9 answers it: version 5's cordoned flag is 4.0's.
	s.add(kmsg.DescribeLogDirs, 0, 4, func() kmsg.Request { return &kmsg.DescribeLogDirsRequest{} }, handle(s.describeLogDirs))

	// Records.
	s.add(kmsg.Produce, s.cfg.MinProduceVersion, maxProduceVersion, func() kmsg.Request { return &kmsg.ProduceRequest{} }, handle(s.produce))
	s.add(kmsg.Fetch, s.cfg.MinFetchVersion, maxFetchVersion, func() kmsg.Request { return &kmsg.FetchRequest{} }, stream(s.fetch))
	s.add(kmsg.ListOffsets, 0, 6, func() kmsg.Request { return &kmsg.ListOffsetsRequest{} }, handle(s.listOffsets))
	s.addLatest(kmsg.DeleteRecords, 0, func() kmsg.Request { return &kmsg.DeleteRecordsRequest{} }, handle(s.deleteRecords))
	s.addLatest(kmsg.InitProducerID, 0, func() kmsg.Request { return &kmsg.InitProducerIDRequest{} }, handle(s.initProducerID))

	// Streams and their configuration.
	s.addLatest(kmsg.CreateTopics, 0, func() kmsg.Request { return &kmsg.CreateTopicsRequest{} }, handle(s.createTopics))
	s.addLatest(kmsg.DeleteTopics, 0, func() kmsg.Request { return &kmsg.DeleteTopicsRequest{} }, handle(s.deleteTopics))
	s.addLatest(kmsg.DescribeConfigs, 0, func() kmsg.Request { return &kmsg.DescribeConfigsRequest{} }, handle(s.describeConfigs))
	s.addLatest(kmsg.IncrementalAlterConfigs, 0, func() kmsg.Request { return &kmsg.IncrementalAlterConfigsRequest{} }, handle(s.incrementalAlterConfigs))

	// Consumer groups.
	s.add(kmsg.FindCoordinator, 0, 3, func() kmsg.Request { return &kmsg.FindCoordinatorRequest{} }, handle(s.findCoordinator))
	s.addLatest(kmsg.JoinGroup, 0, func() kmsg.Request { return &kmsg.JoinGroupRequest{} }, handle(s.joinGroup))
	s.addLatest(kmsg.SyncGroup, 0, func() kmsg.Request { return &kmsg.SyncGroupRequest{} }, handle(s.syncGroup))
	s.addLatest(kmsg.Heartbeat, 0, func() kmsg.Request { return &kmsg.HeartbeatRequest{} }, handle(s.heartbeat))
	s.addLatest(kmsg.LeaveGroup, 0, func() kmsg.Request { return &kmsg.LeaveGroupRequest{} }, handle(s.leaveGroup))
	s.add(kmsg.OffsetCommit, 0, 9, func() kmsg.Request { return &kmsg.OffsetCommitRequest{} }, handle(s.offsetCommit))
	s.add(kmsg.OffsetFetch, 0, 9, func() kmsg.Request { return &kmsg.OffsetFetchRequest{} }, handle(s.offsetFetch))
	s.addLatest(kmsg.DescribeGroups, 0, func() kmsg.Request { return &kmsg.DescribeGroupsRequest{} }, handle(s.describeGroups))
	s.add(kmsg.ListGroups, 0, 4, func() kmsg.Request { return &kmsg.ListGroupsRequest{} }, handle(s.listGroups))
	s.add(kmsg.DeleteGroups, 0, 2, func() kmsg.Request { return &kmsg.DeleteGroupsRequest{} }, handle(s.deleteGroups))

	// Users' SCRAM credentials (KIP-554), which a Kafka admin client
	// administers as it would a Kafka cluster's.
	s.addLatest(kmsg.DescribeUserSCRAMCredentials, 0, func() kmsg.Request { return &kmsg.DescribeUserSCRAMCredentialsRequest{} }, handle(s.describeUserSCRAMCredentials))
	s.addLatest(kmsg.AlterUserSCRAMCredentials, 0, func() kmsg.Request { return &kmsg.AlterUserSCRAMCredentialsRequest{} }, handle(s.alterUserSCRAMCredentials))

	// Answered with what it always is.
	s.addLatest(kmsg.ListPartitionReassignments, 0, func() kmsg.Request { return &kmsg.ListPartitionReassignmentsRequest{} }, handle(s.listPartitionReassignments))
	s.addLatest(kmsg.DescribeACLs, 0, func() kmsg.Request { return &kmsg.DescribeACLsRequest{} }, handle(s.describeACLs))
	s.addLatest(kmsg.CreateACLs, 0, func() kmsg.Request { return &kmsg.CreateACLsRequest{} }, handle(s.createACLs))
	s.addLatest(kmsg.DeleteACLs, 0, func() kmsg.Request { return &kmsg.DeleteACLsRequest{} }, handle(s.deleteACLs))
}

// defaults returns a kmsg message with the defaults Kafka gives its fields
// set, which is what a response starts from. It is an empty message: what a
// handler wants in it goes in after, as the defaults would overwrite it.
func defaults[M interface{ Default() }](m M) M {
	m.Default()
	return m
}
