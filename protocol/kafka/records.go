package kafka

import (
	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// listOffsets tells where a partition's log starts and ends, and where a
// record of a given time is.
func (s *Server) listOffsets(r *request, q *kmsg.ListOffsetsRequest) (*kmsg.ListOffsetsResponse, error) {
	resp := kmsg.NewListOffsetsResponse()
	for _, t := range q.Topics {
		out := kmsg.ListOffsetsResponseTopic{Topic: t.Topic}
		positions := make([]engine.ListOffset, len(t.Partitions))
		for i, p := range t.Partitions {
			positions[i] = engine.ListOffset{Partition: p.Partition, Timestamp: p.Timestamp}
		}
		for _, found := range s.engine.ListOffsets(r.ctx, t.Topic, positions) {
			// Version 0 has the offset in a list, and no timestamp.
			entry := defaults(&kmsg.ListOffsetsResponseTopicPartition{})
			entry.Partition, entry.ErrorCode = found.Partition, int16(codeOf(found.Err))
			entry.OldStyleOffsets, entry.Timestamp, entry.Offset = offsetsOf(found.Offset), found.Timestamp, found.Offset
			out.Partitions = append(out.Partitions, *entry)
		}
		resp.Topics = append(resp.Topics, out)
	}
	return &resp, nil
}

// offsetsOf is a position as version 0 of the protocol gives it: a list of
// the offsets it has room for, with none at all for no position.
func offsetsOf(offset int64) []int64 {
	if offset < 0 {
		return nil
	}
	return []int64{offset}
}

// deleteRecords removes the records below an offset from partitions.
func (s *Server) deleteRecords(r *request, q *kmsg.DeleteRecordsRequest) (*kmsg.DeleteRecordsResponse, error) {
	resp := kmsg.NewDeleteRecordsResponse()
	for _, t := range q.Topics {
		out := kmsg.DeleteRecordsResponseTopic{Topic: t.Topic}
		below := make([]engine.DeleteRecordsPartition, len(t.Partitions))
		for i, p := range t.Partitions {
			below[i] = engine.DeleteRecordsPartition{Partition: p.Partition, Offset: p.Offset}
		}
		for _, after := range s.engine.DeleteRecords(r.ctx, t.Topic, below) {
			out.Partitions = append(out.Partitions, kmsg.DeleteRecordsResponseTopicPartition{
				Partition:    after.Partition,
				LowWatermark: after.LowWatermark,
				ErrorCode:    int16(codeOf(after.Err)),
			})
		}
		resp.Topics = append(resp.Topics, out)
	}
	return &resp, nil
}

// initProducerID gives an idempotent producer its id. A transactional one is
// refused: the broker keeps no transactions.
func (s *Server) initProducerID(r *request, q *kmsg.InitProducerIDRequest) (*kmsg.InitProducerIDResponse, error) {
	resp := kmsg.NewInitProducerIDResponse()
	if q.TransactionalID != nil {
		resp.ErrorCode, resp.ProducerID, resp.ProducerEpoch = int16(errTransactionalIDFailed), -1, -1
		return &resp, nil
	}
	id, epoch, err := s.engine.InitProducerID(r.ctx)
	if err == nil {
		resp.ProducerID, resp.ProducerEpoch = id, epoch
		return &resp, nil
	}
	// No id was given, and the answer says so with none.
	resp.ErrorCode, resp.ProducerID, resp.ProducerEpoch = int16(codeOf(err)), -1, -1
	return &resp, nil
}

// refOf is a partition of a topic, as the engine names it.
func refOf(topic string, partition int32) domain.PartitionRef {
	return domain.PartitionRef{Stream: topic, Partition: partition}
}
