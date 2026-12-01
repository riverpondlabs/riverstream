package kafka

import (
	"fmt"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// produce appends the batches a producer sends, and says where they landed.
//
// A producer that asks for no acknowledgements gets none, so that it is not
// kept waiting. When an append of that kind fails there is nothing to say
// it with, and the connection is closed instead: that is the one way a
// producer is told to look at its metadata again.
func (s *Server) produce(r *request, q *kmsg.ProduceRequest) (*kmsg.ProduceResponse, error) {
	if q.TransactionID != nil {
		// A transactional producer has no coordinator here to vouch
		// for its transactional id.
		return refusedProduce(q, errTransactionalIDFailed, "the broker keeps no transactions"), nil
	}
	if q.Acks != -1 && q.Acks != 0 && q.Acks != 1 {
		// This is answered where a failed append would not be, with no
		// acknowledgements asked for: the producer waits for it.
		return refusedProduce(q, errInvalidRequiredAcks, fmt.Sprintf("acks is %d, where it may be -1, 0 or 1", q.Acks)), nil
	}
	r.suppress = q.Acks == 0

	// Every partition is parsed before any is appended, so that one whose
	// records do not parse is refused on its own. Where each parsed
	// partition is in the request is kept, to put the engine's answer back
	// in its place.
	answers := make([][]engine.PartitionResult, len(q.Topics))
	var req engine.ProduceRequest
	var places [][2]int
	for i, t := range q.Topics {
		answers[i] = make([]engine.PartitionResult, len(t.Partitions))
		for j, p := range t.Partitions {
			batches, err := recordsOf(q.Version, p.Records)
			if err != nil {
				// What does not parse is corrupt, whatever is wrong
				// with it.
				answers[i][j] = engine.PartitionResult{Err: errors.Wrap(err, errors.CorruptRecord)}
				continue
			}
			if len(req.Streams) == 0 || req.Streams[len(req.Streams)-1].Name != t.Topic {
				req.Streams = append(req.Streams, engine.ProduceStream{Name: t.Topic})
			}
			stream := &req.Streams[len(req.Streams)-1]
			stream.Partitions = append(stream.Partitions, engine.ProducePartition{Partition: p.Partition, Batches: batches})
			places = append(places, [2]int{i, j})
		}
	}
	var appended []engine.PartitionResult
	for _, stream := range s.engine.Produce(r.ctx, req) {
		appended = append(appended, stream.Partitions...)
	}
	for k, place := range places {
		answers[place[0]][place[1]] = appended[k]
	}

	failed := false
	resp := kmsg.NewProduceResponse()
	for i, t := range q.Topics {
		out := kmsg.ProduceResponseTopic{Topic: t.Topic}
		for j, p := range t.Partitions {
			entry := appendedIn(p, answers[i][j])
			failed = failed || answers[i][j].Err != nil
			out.Partitions = append(out.Partitions, entry)
		}
		resp.Topics = append(resp.Topics, out)
	}
	if q.Acks == 0 && failed {
		r.close = true
	}
	return &resp, nil
}

// appendedIn is what became of a partition's batches, as the answer gives it.
func appendedIn(p kmsg.ProduceRequestTopicPartition, result engine.PartitionResult) kmsg.ProduceResponseTopicPartition {
	entry := defaults(&kmsg.ProduceResponseTopicPartition{})
	entry.Partition, entry.BaseOffset = p.Partition, result.BaseOffset
	entry.LogAppendTime, entry.LogStartOffset = result.LogAppendTime, result.LogStartOffset
	if result.Err != nil {
		// Nothing was appended: the offsets say so with none.
		entry.ErrorCode, entry.BaseOffset = int16(storageCodeOf(result.Err)), -1
		entry.LogAppendTime, entry.LogStartOffset = -1, -1
		why := result.Err.Error()
		entry.ErrorMessage = &why
	}
	return *entry
}

// refusedProduce is the answer to a produce request that was not taken as a
// whole: every partition in it has the error.
func refusedProduce(q *kmsg.ProduceRequest, code errorCode, why string) *kmsg.ProduceResponse {
	resp := kmsg.NewProduceResponse()
	for _, t := range q.Topics {
		out := kmsg.ProduceResponseTopic{Topic: t.Topic}
		for _, p := range t.Partitions {
			entry := defaults(&kmsg.ProduceResponseTopicPartition{Partition: p.Partition, ErrorCode: int16(code)})
			entry.BaseOffset, entry.ErrorMessage = -1, &why
			out.Partitions = append(out.Partitions, *entry)
		}
		resp.Topics = append(resp.Topics, out)
	}
	return &resp
}

// recordsOf parses the records a producer sent to a partition. From version
// 3 they are record batches, which the log keeps as they are; before it they
// are message sets, which become batches of the records they carry, so that
// a producer of the versions before batches is answered as Kafka answers
// it.
func recordsOf(version int16, data []byte) ([]*record.Batch, error) {
	if version < 3 {
		batches, err := record.ParseMessageSets(data)
		if err != nil {
			return nil, errors.Wrap(err, errors.CorruptRecord)
		}
		return batches, nil
	}
	return batchesOf(data)
}

// batchesOf parses the record batches a producer sent to a partition, of
// which there may be more than one, one after the other. What does not parse
// fails with errors.CorruptRecord, as it does at Kafka: a batch that is not
// written as the format says is corrupt, whatever is wrong with it.
func batchesOf(data []byte) ([]*record.Batch, error) {
	var batches []*record.Batch
	for len(data) > 0 {
		batch, rest, err := record.ParseFirst(data)
		if err != nil {
			return nil, errors.Wrap(err, errors.CorruptRecord)
		}
		batches = append(batches, batch)
		data = rest
	}
	return batches, nil
}
