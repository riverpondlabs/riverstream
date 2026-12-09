package kafka

import (
	"fmt"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// fetch reads what a consumer asks for, waiting for there to be enough of it
// when there is not yet.
//
// Every request is read in full: the broker keeps no fetch session, and
// answers each with session 0, which says so. A client that meant to add to
// a session it was never given reads everything again.
func (s *Server) fetch(r *request, q *kmsg.FetchRequest) (*kmsg.FetchResponse, error) {
	req := engine.FetchRequest{
		MaxWait:  time.Duration(q.MaxWaitMillis) * time.Millisecond,
		MinBytes: q.MinBytes,
		// Before version 3 a request bounds each partition alone, and
		// not the whole read: zero bounds nothing, and the engine's own
		// bound is the read's.
		MaxBytes: q.MaxBytes,
		Streams:  make([]engine.FetchStream, len(q.Topics)),
	}
	for i, t := range q.Topics {
		req.Streams[i].Name = t.Topic
		req.Streams[i].Partitions = make([]engine.FetchPartition, len(t.Partitions))
		for j, p := range t.Partitions {
			req.Streams[i].Partitions[j] = engine.FetchPartition{Partition: p.Partition, Offset: p.FetchOffset, MaxBytes: p.PartitionMaxBytes}
		}
	}
	fetched := s.engine.Fetch(r.ctx, req)
	defer fetched.Close()

	resp := kmsg.NewFetchResponse()
	for i, stream := range fetched.Streams {
		out := kmsg.FetchResponseTopic{Topic: q.Topics[i].Topic}
		for _, read := range stream.Partitions {
			// A partition that could not be read gives what watermarks
			// it has, which are -1 when it is not there.
			entry := defaults(&kmsg.FetchResponseTopicPartition{Partition: read.Partition})
			if read.Err != nil {
				entry.ErrorCode = int16(codeOf(read.Err))
			}
			entry.HighWatermark, entry.LastStableOffset, entry.LogStartOffset = read.LogEndOffset, read.LastStableOffset, read.LogStartOffset
			if reader := read.Batches(); reader != nil {
				batches, err := reader.ReadAll(r.ctx)
				if err != nil {
					return nil, fmt.Errorf("kafka: a fetch in version %d: %w", q.Version, err)
				}
				if q.Version < 4 {
					// A consumer before version 4 reads message sets,
					// which the batches are written back as, in the
					// message format its version reads.
					sets, err := record.AppendMessageSets(nil, batches, messageFormatOf(q.Version))
					if err != nil {
						return nil, fmt.Errorf("kafka: a fetch in version %d: %w", q.Version, err)
					}
					entry.RecordBatches = sets
				} else {
					for _, b := range batches {
						entry.RecordBatches = append(entry.RecordBatches, b.Bytes()...)
					}
				}
			}
			// A partition that gives back nothing carries an empty
			// payload, not a null one: Kafka writes the size 0, and a
			// client that counts the bytes it is handed (kafka-go's
			// reader, sarama's consumer) takes -1 for a broken answer.
			if entry.RecordBatches == nil {
				entry.RecordBatches = []byte{}
			}
			out.Partitions = append(out.Partitions, *entry)
		}
		resp.Topics = append(resp.Topics, out)
	}
	return &resp, nil
}

// messageFormatOf is the message format a fetch request's version reads: a
// consumer in version 0 reads the messages of the first format, which carry
// no timestamp, and one in the three versions after reads the messages of the
// second.
func messageFormatOf(version int16) byte {
	if version == 0 {
		return 0
	}
	return 1
}

// refusedFetch is the answer to a fetch request that was not taken as a
// whole: every partition in it has the error.
func refusedFetch(q *kmsg.FetchRequest, code errorCode, why string) *kmsg.FetchResponse {
	resp := kmsg.NewFetchResponse()
	for _, t := range q.Topics {
		out := kmsg.FetchResponseTopic{Topic: t.Topic}
		for _, p := range t.Partitions {
			out.Partitions = append(out.Partitions, kmsg.FetchResponseTopicPartition{
				Partition: p.Partition,
				ErrorCode: int16(code),
				// The watermarks of a partition that is not read are
				// none, and its payload is the empty one a read gives.
				HighWatermark:    -1,
				LastStableOffset: -1,
				LogStartOffset:   -1,
				RecordBatches:    []byte{},
			})
		}
		resp.Topics = append(resp.Topics, out)
	}
	return &resp
}
