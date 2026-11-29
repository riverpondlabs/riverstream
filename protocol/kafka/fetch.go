package kafka

import (
	"time"

	"github.com/riverpondlabs/riverstream/engine"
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

	resp := kmsg.NewFetchResponse()
	for i, stream := range fetched {
		out := kmsg.FetchResponseTopic{Topic: q.Topics[i].Topic}
		for _, read := range stream.Partitions {
			// A partition that could not be read gives what watermarks
			// it has, which are -1 when it is not there.
			entry := defaults(&kmsg.FetchResponseTopicPartition{Partition: read.Partition})
			if read.Err != nil {
				entry.ErrorCode = int16(codeOf(read.Err))
			}
			entry.HighWatermark, entry.LastStableOffset, entry.LogStartOffset = read.LogEndOffset, read.LastStableOffset, read.LogStartOffset
			for _, b := range read.Batches {
				entry.RecordBatches = append(entry.RecordBatches, b.Bytes()...)
			}
			out.Partitions = append(out.Partitions, *entry)
		}
		resp.Topics = append(resp.Topics, out)
	}
	return &resp, nil
}
