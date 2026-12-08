package kafka

import (
	stderrors "errors"
	"net"
	"slices"
	"strconv"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// metadata tells a client what is in the cluster: the one broker there is,
// and the streams it asked after, in the order it asked.
//
// A client may ask for a topic that does not exist. When both the client and
// the broker are set to have topics made on demand, the topic is made with
// the default partitions rather than answered with an error. A client of the
// versions before 4 cannot say whether it wants a missing topic made: its
// ask is one to make it, as every ask was before the saying began.
func (s *Server) metadata(r *request, q *kmsg.MetadataRequest) (*kmsg.MetadataResponse, error) {
	host, port := r.listener()
	resp := kmsg.NewMetadataResponse()
	resp.ClusterID, resp.ControllerID = &s.cfg.ClusterID, s.cfg.NodeID
	resp.Brokers = []kmsg.MetadataResponseBroker{{NodeID: s.cfg.NodeID, Host: host, Port: port}}

	// Nothing asked for is everything.
	if len(q.Topics) == 0 {
		streams, err := s.engine.ListStreams(r.ctx, nil)
		if err != nil {
			return nil, err
		}
		for _, stream := range streams {
			resp.Topics = append(resp.Topics, s.topicIn(stream))
		}
		return &resp, nil
	}

	// A topic is asked for by name or, from version 10, by id. An id is
	// answered with the stream's name, which is what a client works with.
	wanted := make([]kmsg.MetadataRequestTopic, 0, len(q.Topics))
	var names []string
	for _, t := range q.Topics {
		if t.Topic == nil {
			if domain.ID(t.TopicID).IsZero() {
				// Neither a name nor an id.
				continue
			}
			stream, err := s.engine.GetStreamByID(r.ctx, domain.ID(t.TopicID))
			if err != nil {
				if !stderrors.Is(err, errors.UnknownStream) {
					return nil, err
				}
				// The id is one this cluster never gave, or no longer
				// stands behind: it stays as asked, to be refused.
				wanted = append(wanted, t)
				continue
			}
			name := stream.Name
			t.Topic = &name
		}
		wanted, names = append(wanted, t), append(names, *t.Topic)
	}

	// From version 4 a client says whether a missing topic may be made
	// (KIP-430). Before it there was no saying no: every ask after a topic
	// nobody made was one to make it, which is how the broker reads those
	// versions still.
	allow := q.AllowAutoTopicCreation || q.Version < 4
	if allow && s.engine.AutoCreateStreams() {
		// A missing topic is made rather than reported, so that a
		// client finding a topic nobody made yet finds it there.
		if _, err := s.engine.EnsureStreams(r.ctx, names); err != nil {
			return nil, err
		}
	}
	streams, err := s.engine.ListStreams(r.ctx, names)
	if err != nil {
		return nil, err
	}
	found := make(map[string]domain.Stream, len(streams))
	for _, stream := range streams {
		found[stream.Name] = stream
	}
	for _, t := range wanted {
		switch t.Topic {
		case nil:
			// A client that asked by id is answered in its terms.
			resp.Topics = append(resp.Topics, *defaults(&kmsg.MetadataResponseTopic{ErrorCode: int16(errUnknownTopicID), TopicID: t.TopicID}))
		default:
			if stream, ok := found[*t.Topic]; ok {
				resp.Topics = append(resp.Topics, s.topicIn(stream))
			} else {
				resp.Topics = append(resp.Topics, *defaults(&kmsg.MetadataResponseTopic{ErrorCode: int16(errUnknownTopicOrPartition), Topic: t.Topic}))
			}
		}
	}
	return &resp, nil
}

// topicIn is a stream's entry in metadata. Every partition is led by the one
// broker there is, which is its only replica, and in sync.
func (s *Server) topicIn(stream domain.Stream) kmsg.MetadataResponseTopic {
	name := stream.Name
	out := defaults(&kmsg.MetadataResponseTopic{Topic: &name, TopicID: [16]byte(stream.ID), IsInternal: engine.IsInternalStream(name)})
	for p := int32(0); p < stream.Partitions; p++ {
		partition := defaults(&kmsg.MetadataResponseTopicPartition{Partition: p, Leader: s.cfg.NodeID})
		partition.Replicas, partition.ISR = []int32{s.cfg.NodeID}, []int32{s.cfg.NodeID}
		out.Partitions = append(out.Partitions, *partition)
	}
	return *out
}

// describeCluster tells of the cluster: the one broker there is, which is
// its controller too. What is asked after, brokers or controllers, is given
// back as asked: the node is each.
func (s *Server) describeCluster(r *request, q *kmsg.DescribeClusterRequest) (*kmsg.DescribeClusterResponse, error) {
	resp := kmsg.NewDescribeClusterResponse()
	// Version 0 has no endpoint type, and asked for brokers. After it, 1
	// is brokers and 2 controllers.
	brokers, controllers := q.EndpointType == 1, q.EndpointType == 2
	if q.Version == 0 {
		brokers = true
	}
	if !brokers && !controllers {
		resp.ErrorCode = int16(errUnsupportedVersion)
		why := "the endpoint type " + strconv.Itoa(int(q.EndpointType)) + " is not one the broker knows"
		resp.ErrorMessage = &why
		return &resp, nil
	}
	host, port := r.listener()
	resp.EndpointType, resp.ClusterID, resp.ControllerID = q.EndpointType, s.cfg.ClusterID, s.cfg.NodeID
	resp.Brokers = []kmsg.DescribeClusterResponseBroker{{NodeID: s.cfg.NodeID, Host: host, Port: port}}
	return &resp, nil
}

// describeTopicPartitions tells of topics a page at a time, which is how a
// client lists a cluster without being given all of it at once. The topics
// named come in the order named, and all of them in order of name. A page
// that ends before everything is told says where the next is to start, in
// its cursor: the topic, and the partition in it.
func (s *Server) describeTopicPartitions(r *request, q *kmsg.DescribeTopicPartitionsRequest) (*kmsg.DescribeTopicPartitionsResponse, error) {
	resp := kmsg.NewDescribeTopicPartitionsResponse()
	room := int(q.ResponsePartitionLimit)
	if room <= 0 {
		room = defaultPartitionLimit
	}

	names := make([]string, 0, len(q.Topics))
	for _, t := range q.Topics {
		names = append(names, t.Topic)
	}
	if len(names) == 0 {
		streams, err := s.engine.ListStreams(r.ctx, nil)
		if err != nil {
			return nil, err
		}
		for _, stream := range streams {
			names = append(names, stream.Name)
		}
		names = slices.Compact(slices.Sorted(slices.Values(names)))
	}

	// The cursor names the topic the page starts with, and the partition
	// in it: what comes before that was told.
	cursor := q.Cursor
	for i, name := range names {
		first := int32(0)
		if cursor != nil {
			if name != cursor.Topic {
				continue
			}
			first, cursor = cursor.Partition, nil
		}
		out := defaults(&kmsg.DescribeTopicPartitionsResponseTopic{Topic: &name})
		stream, err := s.engine.GetStream(r.ctx, name)
		if err != nil {
			out.ErrorCode = int16(codeOf(err))
			resp.Topics = append(resp.Topics, *out)
			continue
		}
		if first >= stream.Partitions {
			// The page before ended with this topic, and it has
			// nothing left to tell.
			continue
		}
		out.TopicID, out.IsInternal = [16]byte(stream.ID), engine.IsInternalStream(name)
		out.Partitions = s.partitionsIn(stream, first, &room)
		resp.Topics = append(resp.Topics, *out)
		if room > 0 {
			continue
		}
		// The page is full. Where the next one starts depends on whether
		// the topic was finished.
		rest := first + int32(len(out.Partitions))
		switch {
		case rest < stream.Partitions:
			resp.NextCursor = &kmsg.DescribeTopicPartitionsResponseNextCursor{Topic: name, Partition: rest}
		case i < len(names)-1:
			resp.NextCursor = &kmsg.DescribeTopicPartitionsResponseNextCursor{Topic: names[i+1]}
		}
		if resp.NextCursor != nil {
			break
		}
	}
	return &resp, nil
}

// defaultPartitionLimit is a page of partitions when a client asks for none:
// Kafka's default.
const defaultPartitionLimit = 2000

// partitionsIn is a stream's partitions from the first one on, as many as
// the page has room for, which it takes from room.
func (s *Server) partitionsIn(stream domain.Stream, from int32, room *int) []kmsg.DescribeTopicPartitionsResponseTopicPartition {
	var out []kmsg.DescribeTopicPartitionsResponseTopicPartition
	for p := from; p < stream.Partitions && *room > 0; p++ {
		*room--
		partition := defaults(&kmsg.DescribeTopicPartitionsResponseTopicPartition{Partition: p, LeaderID: s.cfg.NodeID})
		partition.Replicas, partition.ISR = []int32{s.cfg.NodeID}, []int32{s.cfg.NodeID}
		out = append(out, *partition)
	}
	return out
}

// listener is the address clients reach the broker on: the one the broker is
// set to hand out, or, failing that, the one this connection came in on.
func (r *request) listener() (string, int32) {
	if advertised := r.conn.server.cfg.AdvertisedListener; advertised != "" {
		if host, port, err := net.SplitHostPort(advertised); err == nil {
			if n, err := strconv.ParseInt(port, 10, 32); err == nil {
				return host, int32(n)
			}
		}
	}
	if addr, ok := r.conn.conn.LocalAddr().(*net.TCPAddr); ok {
		return addr.IP.String(), int32(addr.Port)
	}
	host, port, _ := net.SplitHostPort(r.conn.conn.LocalAddr().String())
	n, _ := strconv.ParseInt(port, 10, 32)
	return host, int32(n)
}
