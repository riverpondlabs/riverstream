package kafka

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// fetch reads what a consumer asks for, waiting for there to be enough of it
// when there is not yet.
//
// Every request is read in full: the broker keeps no fetch session, and
// answers each with session 0, which says so. A client that meant to add to
// a session it was never given reads everything again.
//
// The answer is written as its records are had, a window of a partition's log
// at a time, and not had whole before a byte of it goes out. A client that
// asked for more than it read was had the broker keep all of it for as long
// as it took.
func (s *Server) fetch(r *request, q *kmsg.FetchRequest) (*streamed, error) {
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
	body := &fetchBody{ctx: r.ctx, version: q.Version, streams: fetched.Streams}
	size, err := body.measure()
	if err != nil {
		fetched.Close()
		return nil, fmt.Errorf("kafka: a fetch in version %d: %w", q.Version, err)
	}
	return &streamed{
		head: appendResponseHeader(protocol.NewFrame(64), r.header.correlationID, body.flexible()),
		body: protocol.NewBody(size, body.next, fetched.Close),
	}, nil
}

// fetchBody is a fetch's answer from behind its response header. The
// envelope, which kmsg writes only whole with the records in it, is written
// here by hand a part at a time as the answer goes out, with the records
// between its parts as the engine has them from the log.
type fetchBody struct {
	ctx     context.Context
	version int16
	// streams is what the engine read, which says of every partition where
	// its log is, and what it has to give.
	streams []engine.FetchedStream
	// topic and partition are the place in the answer that is being
	// written, and flat the place of that partition among all of them.
	topic, partition, flat int
	// open says the partition's head is written and its tag section is
	// not: what comes next starts with it.
	open bool
	// phase is what the answer is at.
	phase int
	// scratch is where a part of the envelope is written, the same buffer
	// for each: a part is written to the connection before the next is
	// made.
	scratch []byte
	// reader gives the records of the partition at, as the phase of the
	// records comes to each version's format.
	reader *engine.BatchReader
	// sets and sizes are, for a consumer before version 4, what the
	// records of a partition come to as the message set it is read as,
	// which is known only once they are made into one, before the answer's
	// size can be said: the set itself where it came in one window, to be
	// written from here, and how many bytes it is in every case. A
	// partition whose records came in more windows than one has no set
	// here: its set is made again as it is written. And pending is the set
	// to give next.
	sets [][]byte
	// keptSets is how many bytes of sets are in sets, which
	// maxKeptMessageSets bounds.
	keptSets int
	sizes    []int
	pending  []byte
}

// maxKeptMessageSets bounds how much of an answer read by a consumer before
// version 4 is kept from being measured to being written. The set of a
// partition whose records came in one window is kept to be written as it was
// measured; a set that would take the kept sets past this many bytes is let
// go instead, and made again as it is written. That reads the records twice,
// but an answer for a consumer that asks for much does not hold all of its
// sets at once. It is a variable so that a test can shrink it.
var maxKeptMessageSets = 8 << 20

// The phases of an answer.
const (
	phaseIntro = iota
	phaseTopic
	phasePartition
	phaseRecords
	phaseOver
)

// measure is what the answer has to say, in bytes, which the frame's length
// says before any of it is written. The envelope is measured by writing it;
// the records are what the engine planned, from version 4 on, where they go
// out as they are kept. Before it a consumer reads a message set, whose
// length is known only once the records are made into one: they are made
// here, and kept where they came in one window.
func (f *fetchBody) measure() (int, error) {
	if f.version < 4 {
		n := 0
		for i := range f.streams {
			n += len(f.streams[i].Partitions)
		}
		f.sets, f.sizes = make([][]byte, n), make([]int, n)
	}
	n := len(f.appendIntro(f.scratch[:0]))
	for i := range f.streams {
		t := &f.streams[i]
		n += len(f.appendTopic(f.scratch[:0], t))
		for j := range t.Partitions {
			p := &t.Partitions[j]
			size := p.Bytes
			if f.version < 4 && p.Bytes > 0 {
				var err error
				if f.sizes[f.flat], err = f.messageSet(p, f.flat); err != nil {
					return 0, err
				}
				size = f.sizes[f.flat]
			}
			n += len(f.appendPartition(f.scratch[:0], p, size)) + size
			if f.flexible() {
				n++
			}
			f.flat++
		}
		if f.flexible() {
			n++
		}
	}
	if f.flexible() {
		n++
	}
	f.flat = 0
	return n, nil
}

// messageSet makes the records a partition has to give into the message set a
// consumer before version 4 reads, and returns how many bytes it comes to.
// The records are had from the log a window at a time: a partition whose
// records come in one window has its set kept, to be written from here; one
// whose come in more has them had again as they are written, for the answer
// is not to hold all of the set while the client reads it.
func (f *fetchBody) messageSet(p *engine.FetchedPartition, at int) (int, error) {
	magic := messageFormatOf(f.version)
	r := p.Batches()
	window, err := r.NextWindow(f.ctx)
	if err != nil {
		return 0, err
	}
	sets, err := record.AppendMessageSets(nil, window, magic)
	if err != nil {
		return 0, err
	}
	size := len(sets)
	window, err = r.NextWindow(f.ctx)
	if err == io.EOF {
		// The records came in one window. The set is kept to be written
		// from here when the answer has room for it, and made again from
		// the records as it is written otherwise.
		if sets == nil {
			sets = []byte{}
		}
		if f.keptSets+len(sets) <= maxKeptMessageSets {
			f.sets[at] = sets
			f.keptSets += len(sets)
		}
		return size, nil
	}
	for err == nil {
		if sets, err = record.AppendMessageSets(nil, window, magic); err != nil {
			return 0, err
		}
		size += len(sets)
		window, err = r.NextWindow(f.ctx)
	}
	if err != io.EOF {
		return 0, err
	}
	return size, nil
}

// next gives the next part of the answer, and io.EOF once they are all given.
// A part is the connection's before the next is made.
func (f *fetchBody) next() ([]byte, error) {
	for {
		switch f.phase {
		case phaseIntro:
			f.phase = phaseTopic
			return f.appendIntro(f.scratch[:0]), nil
		case phaseTopic:
			dst := f.appendPartitionTag(f.scratch[:0])
			if f.topic == len(f.streams) {
				// The answer is over. What the flexible versions
				// have left is the tag section of the last topic
				// and of the answer.
				f.phase = phaseOver
				if !f.flexible() {
					return nil, io.EOF
				}
				if f.topic > 0 {
					dst = append(dst, 0)
				}
				return append(dst, 0), nil
			}
			if f.flexible() && f.topic > 0 {
				// The tag section of the topic before.
				dst = append(dst, 0)
			}
			f.partition, f.phase = 0, phasePartition
			return f.appendTopic(dst, &f.streams[f.topic]), nil
		case phasePartition:
			if f.partition == len(f.streams[f.topic].Partitions) {
				f.topic, f.phase = f.topic+1, phaseTopic
				continue
			}
			p := &f.streams[f.topic].Partitions[f.partition]
			dst := f.appendPartitionTag(f.scratch[:0])
			size := p.Bytes
			if f.version < 4 && p.Bytes > 0 {
				size = f.sizes[f.flat]
				switch {
				case size > 0 && f.sets[f.flat] != nil:
					f.pending = f.sets[f.flat]
				case f.sets[f.flat] == nil:
					// The records came in more windows than
					// one: they are had again, a window at a
					// time.
					f.reader = p.Batches()
				}
			} else if size > 0 {
				f.reader = p.Batches()
			}
			f.flat++
			f.partition++
			f.open, f.phase = true, phaseRecords
			return f.appendPartition(dst, p, size), nil
		case phaseRecords:
			if f.pending != nil {
				sets := f.pending
				f.pending = nil
				return sets, nil
			}
			if f.reader != nil {
				piece, err := f.records()
				if piece != nil || err != nil {
					return piece, err
				}
				f.reader = nil
			}
			f.phase = phasePartition
		case phaseOver:
			return nil, io.EOF
		}
	}
}

// records gives the next piece of the partition's records: a batch as it is
// kept from version 4 on, and before it a window of them made into a message
// set. It returns nil, nil once they are all given.
func (f *fetchBody) records() ([]byte, error) {
	for {
		if f.version >= 4 {
			b, err := f.reader.Next(f.ctx)
			if err == io.EOF {
				return nil, nil
			}
			if err != nil {
				return nil, err
			}
			if piece := b.Bytes(); len(piece) > 0 {
				return piece, nil
			}
			continue
		}
		window, err := f.reader.NextWindow(f.ctx)
		if err == io.EOF {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		sets, err := record.AppendMessageSets(nil, window, messageFormatOf(f.version))
		if err != nil {
			return nil, err
		}
		if len(sets) > 0 {
			return sets, nil
		}
	}
}

// flexible says whether the version is written the flexible way.
func (f *fetchBody) flexible() bool {
	return f.version >= 12
}

// appendIntro appends what stands before the topics: the throttle time from
// version 1, the top-level error and the session from version 7, and the
// topics. Nothing is throttled, nothing failed, and the broker keeps no
// session.
func (f *fetchBody) appendIntro(dst []byte) []byte {
	if f.version >= 1 {
		dst = binary.BigEndian.AppendUint32(dst, 0)
	}
	if f.version >= 7 {
		dst = binary.BigEndian.AppendUint16(dst, 0)
		dst = binary.BigEndian.AppendUint32(dst, 0)
	}
	return appendArray(dst, len(f.streams), f.flexible())
}

// appendTopic appends a topic's name and how many partitions follow it.
func (f *fetchBody) appendTopic(dst []byte, t *engine.FetchedStream) []byte {
	if f.flexible() {
		dst = binary.AppendUvarint(dst, uint64(len(t.Name)+1))
	} else {
		dst = binary.BigEndian.AppendUint16(dst, uint16(len(t.Name)))
	}
	dst = append(dst, t.Name...)
	return appendArray(dst, len(t.Partitions), f.flexible())
}

// appendPartition appends a partition's head: which it is, why it could not
// be read if it could not, where its log is, and how many bytes of records
// follow. It is what kmsg writes of a FetchResponseTopicPartition that has
// its defaults, as the answer starts from one: no last stable offset, log
// start or preferred read replica is named until the engine's are, a stream
// has no transactions to have aborted, and no replica but the one.
func (f *fetchBody) appendPartition(dst []byte, p *engine.FetchedPartition, records int) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(p.Partition))
	dst = binary.BigEndian.AppendUint16(dst, uint16(codeOf(p.Err)))
	dst = binary.BigEndian.AppendUint64(dst, uint64(p.LogEndOffset))
	if f.version >= 4 {
		dst = binary.BigEndian.AppendUint64(dst, uint64(p.LastStableOffset))
	}
	if f.version >= 5 {
		dst = binary.BigEndian.AppendUint64(dst, uint64(p.LogStartOffset))
	}
	if f.version >= 4 {
		// The aborted transactions, of which there are none: the null
		// array, which a byte says in the flexible versions.
		if f.flexible() {
			dst = append(dst, 0)
		} else {
			dst = binary.BigEndian.AppendUint32(dst, ^uint32(0))
		}
	}
	if f.version >= 11 {
		dst = binary.BigEndian.AppendUint32(dst, ^uint32(0))
	}
	// The records, which a partition with none gives as the empty set
	// and not a null one: Kafka writes the size 0, and a client that
	// counts the bytes it is handed (kafka-go's reader, sarama's consumer)
	// takes -1 for a broken answer.
	if f.flexible() {
		return binary.AppendUvarint(dst, uint64(records+1))
	}
	return binary.BigEndian.AppendUint32(dst, uint32(records))
}

// appendPartitionTag appends the tag section the flexible versions have
// after a partition's records, where one is written and waiting: it goes with
// what follows it rather than in a write of its own.
func (f *fetchBody) appendPartitionTag(dst []byte) []byte {
	if !f.flexible() {
		return dst
	}
	if f.open {
		dst = append(dst, 0)
		f.open = false
	}
	return dst
}

// appendArray appends how many elements an array has.
func appendArray(dst []byte, n int, flexible bool) []byte {
	if flexible {
		return binary.AppendUvarint(dst, uint64(n+1))
	}
	return binary.BigEndian.AppendUint32(dst, uint32(n))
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
