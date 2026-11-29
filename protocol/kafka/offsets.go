package kafka

import (
	"context"
	"maps"
	"slices"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/engine/coordinator"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// offsetCommit stores the positions a group has read to. Each position is
// stored or refused on its own.
func (s *Server) offsetCommit(r *request, q *kmsg.OffsetCommitRequest) (*kmsg.OffsetCommitResponse, error) {
	req := coordinator.CommitRequest{
		Group:      q.Group,
		MemberID:   q.MemberID,
		InstanceID: textOf(q.InstanceID),
		Generation: q.Generation,
	}
	for _, t := range q.Topics {
		for _, p := range t.Partitions {
			req.Commits = append(req.Commits, store.OffsetCommit{
				Partition:   refOf(t.Topic, p.Partition),
				Offset:      p.Offset,
				LeaderEpoch: p.LeaderEpoch,
				Metadata:    p.Metadata,
			})
		}
	}
	committed := s.groups.Commit(r.ctx, req)

	resp := kmsg.NewOffsetCommitResponse()
	k := 0
	for _, t := range q.Topics {
		out := kmsg.OffsetCommitResponseTopic{Topic: t.Topic}
		for range t.Partitions {
			out.Partitions = append(out.Partitions, kmsg.OffsetCommitResponseTopicPartition{
				Partition: committed[k].Partition.Partition,
				ErrorCode: int16(codeOf(committed[k].Err)),
			})
			k++
		}
		resp.Topics = append(resp.Topics, out)
	}
	return &resp, nil
}

// offsetFetch tells a group's committed positions. Up to version 7 a request
// names one group; from version 8, any number, each with its own answer.
func (s *Server) offsetFetch(r *request, q *kmsg.OffsetFetchRequest) (*kmsg.OffsetFetchResponse, error) {
	resp := kmsg.NewOffsetFetchResponse()
	if q.Version >= 8 {
		for _, g := range q.Groups {
			topics := make([]offsetTopic, len(g.Topics))
			for i, t := range g.Topics {
				topics[i] = offsetTopic{topic: t.Topic, partitions: t.Partitions}
			}
			committed, code := s.committedOf(r.ctx, g.Group, topics)
			out := kmsg.OffsetFetchResponseGroup{Group: g.Group, ErrorCode: int16(code)}
			for _, t := range committed {
				out.Topics = append(out.Topics, groupTopicIn(t))
			}
			resp.Groups = append(resp.Groups, out)
		}
		return &resp, nil
	}

	topics := make([]offsetTopic, len(q.Topics))
	for i, t := range q.Topics {
		topics[i] = offsetTopic{topic: t.Topic, partitions: t.Partitions}
	}
	committed, code := s.committedOf(r.ctx, q.Group, topics)
	resp.ErrorCode = int16(code)
	for _, t := range committed {
		resp.Topics = append(resp.Topics, topicOffsetsIn(t))
	}
	return &resp, nil
}

// offsetTopic is what an OffsetFetch asks of a topic: its name, and the
// partitions to tell of.
type offsetTopic struct {
	topic      string
	partitions []int32
}

// committedTopic is a group's positions in a topic, in the order the request
// asked for them.
type committedTopic struct {
	topic     string
	positions []committedPosition
}

// committedPosition is a group's position in a partition.
type committedPosition struct {
	partition int32
	offset    store.CommittedOffset
}

// committedOf is a group's positions in the topics asked for, in the order
// asked, with the partitions asked for in theirs; a partition the group
// committed nothing to is uncommitted. A topic named with no partitions asks
// for every position the group has in it, by partition, and no topic at all
// for every position it has anywhere, by topic and partition.
func (s *Server) committedOf(ctx context.Context, group string, topics []offsetTopic) ([]committedTopic, errorCode) {
	// One look at everything there is serves a topic named with no
	// partitions, and a request that names no topic at all.
	everything := len(topics) == 0
	for _, t := range topics {
		everything = everything || len(t.partitions) == 0
	}
	var refs []domain.PartitionRef
	if !everything {
		for _, t := range topics {
			for _, p := range t.partitions {
				refs = append(refs, refOf(t.topic, p))
			}
		}
	}
	committed, err := s.groups.FetchOffsets(ctx, group, refs)
	if err != nil {
		return nil, codeOf(err)
	}
	if !everything {
		out := make([]committedTopic, len(topics))
		for i, t := range topics {
			out[i] = committedTopic{topic: t.topic}
			for _, p := range t.partitions {
				out[i].positions = append(out[i].positions, committedPosition{partition: p, offset: committedAt(committed, t.topic, p)})
			}
		}
		return out, errNone
	}
	// What the group has by topic, each topic's partitions in order.
	inTopic := make(map[string][]int32)
	for ref := range committed {
		inTopic[ref.Stream] = append(inTopic[ref.Stream], ref.Partition)
	}
	for topic, partitions := range inTopic {
		inTopic[topic] = slices.Sorted(slices.Values(partitions))
	}
	if len(topics) == 0 {
		topics = make([]offsetTopic, 0, len(inTopic))
		for _, topic := range slices.Sorted(maps.Keys(inTopic)) {
			topics = append(topics, offsetTopic{topic: topic})
		}
	}
	out := make([]committedTopic, len(topics))
	for i, t := range topics {
		out[i] = committedTopic{topic: t.topic}
		for _, p := range inTopic[t.topic] {
			out[i].positions = append(out[i].positions, committedPosition{partition: p, offset: committedAt(committed, t.topic, p)})
		}
	}
	return out, errNone
}

// committedAt is a group's position in a partition, which is uncommitted
// when the map has none: as for a partition the group never read.
func committedAt(committed map[domain.PartitionRef]store.CommittedOffset, topic string, partition int32) store.CommittedOffset {
	if c, ok := committed[refOf(topic, partition)]; ok {
		return c
	}
	return store.Uncommitted()
}

// topicOffsetsIn is a topic's positions as the one-group answer gives them.
func topicOffsetsIn(t committedTopic) kmsg.OffsetFetchResponseTopic {
	out := kmsg.OffsetFetchResponseTopic{Topic: t.topic}
	for _, p := range t.positions {
		entry := defaults(&kmsg.OffsetFetchResponseTopicPartition{})
		entry.Partition, entry.Offset, entry.LeaderEpoch = p.partition, p.offset.Offset, p.offset.LeaderEpoch
		// A position with no note has an empty one, as at Kafka, and
		// not a null.
		note := ""
		if p.offset.Metadata != nil {
			note = *p.offset.Metadata
		}
		entry.Metadata = &note
		out.Partitions = append(out.Partitions, *entry)
	}
	return out
}

// groupTopicIn is a topic's positions as the many-groups answer gives them,
// which is the same in a type of its own.
func groupTopicIn(t committedTopic) kmsg.OffsetFetchResponseGroupTopic {
	one := topicOffsetsIn(t)
	out := kmsg.OffsetFetchResponseGroupTopic{Topic: one.Topic}
	for _, p := range one.Partitions {
		out.Partitions = append(out.Partitions, kmsg.OffsetFetchResponseGroupTopicPartition{
			Partition:   p.Partition,
			Offset:      p.Offset,
			LeaderEpoch: p.LeaderEpoch,
			Metadata:    p.Metadata,
		})
	}
	return out
}
