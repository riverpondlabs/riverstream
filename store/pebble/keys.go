package pebble

import (
	"bytes"
	"encoding/binary"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// The keyspace, by the byte every key starts with. A stream's records are
// all under its id, so that deleting the stream is a delete of each range.
const (
	metaPrefix     = 'm' // a setting, by its key
	streamPrefix   = 's' // a stream, by its name
	streamIDPrefix = 'i' // a stream's name, by its id
	configPrefix   = 'c' // a configuration entry, by stream and name
	partPrefix     = 'p' // a partition's watermarks, by stream and partition
	batchPrefix    = 'b' // a record batch's header, by stream, partition and offset
	dataPrefix     = 'd' // a record batch's bytes, by the same
	producerPrefix = 'r' // an idempotent producer's state, by stream, partition and producer
	nextIDPrefix   = 'n' // the next idempotent producer id
	groupPrefix    = 'g' // a consumer group, by its name
	offsetPrefix   = 'o' // a committed position, by group, stream and partition
	byStreamPrefix = 'O' // a committed position again, by stream, group and partition
	userPrefix     = 'u' // a credential, by user and mechanism
)

// How many bytes a stream's id, a partition's number and an offset take in
// a key.
const (
	idLen        = 16
	partitionLen = 4
	offsetLen    = 8
)

// namePart writes a name by its length, so that a name is told from the key
// it is in whatever it holds.
func namePart(name string) []byte {
	part := make([]byte, 4, 4+len(name))
	binary.BigEndian.PutUint32(part, uint32(len(name)))
	return append(part, name...)
}

// splitName reads the name a key starts with, and what follows it.
func splitName(key []byte) (name string, rest []byte, ok bool) {
	if len(key) < 4 {
		return "", nil, false
	}
	n := int(binary.BigEndian.Uint32(key))
	if len(key) < 4+n {
		return "", nil, false
	}
	return string(key[4 : 4+n]), key[4+n:], true
}

// streamKey is where a stream is, by its name.
func streamKey(name string) []byte {
	return append([]byte{streamPrefix}, name...)
}

// streamIDKey is where a stream's name is, by its id.
func streamIDKey(id domain.ID) []byte {
	return append([]byte{streamIDPrefix}, id[:]...)
}

// streamRange is the range of every key of a stream's under a prefix.
func streamRange(prefix byte, id domain.ID) (start, end []byte) {
	start = append([]byte{prefix}, id[:]...)
	return start, successor(start)
}

// partitionPrefix is the start of every key of a partition's under a prefix.
func partitionPrefix(prefix byte, id domain.ID, partition int32) []byte {
	k := make([]byte, 1+idLen+partitionLen)
	k[0] = prefix
	copy(k[1:], id[:])
	binary.BigEndian.PutUint32(k[1+idLen:], uint32(partition))
	return k
}

// batchAt is where a batch's header or bytes are: the partition's prefix
// under the given one, and the offset the batch starts at.
func batchAt(prefix byte, id domain.ID, partition int32, first int64) []byte {
	return binary.BigEndian.AppendUint64(partitionPrefix(prefix, id, partition), uint64(first))
}

// offsetOf reads the offset a batch's key names.
func offsetOf(key []byte) (int64, bool) {
	if len(key) != 1+idLen+partitionLen+offsetLen {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(key[len(key)-offsetLen:])), true
}

// producerKey is where an idempotent producer's state on a partition is.
func producerKey(id domain.ID, partition int32, producer int64) []byte {
	return binary.BigEndian.AppendUint64(partitionPrefix(producerPrefix, id, partition), uint64(producer))
}

// producerOf reads the producer a producer's key names.
func producerOf(key []byte) (int64, bool) {
	if len(key) != 1+idLen+partitionLen+offsetLen {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(key[len(key)-offsetLen:])), true
}

// groupKey is where a consumer group is, by its name.
func groupKey(name string) []byte {
	return append([]byte{groupPrefix}, name...)
}

// offsetGroupKey is the start of every key of a group's committed
// positions, so that a group's positions are a range.
func offsetGroupKey(group string) []byte {
	return append([]byte{offsetPrefix}, namePart(group)...)
}

// offsetKey is where a group's committed position to a partition is: the
// group's name, then the stream and the partition.
func offsetKey(group string, id domain.ID, partition int32) []byte {
	k := append(offsetGroupKey(group), id[:]...)
	return binary.BigEndian.AppendUint32(k, uint32(partition))
}

// groupRange is the range of a group's committed positions.
func groupRange(group string) (start, end []byte) {
	start = offsetGroupKey(group)
	return start, successor(start)
}

// metaKey is where a setting is.
func metaKey(key string) []byte {
	return append([]byte{metaPrefix}, key...)
}

// byStreamKey is the same position again, by stream first: it is how a
// stream that is deleted finds the positions committed to it without reading
// every group's.
func byStreamKey(id domain.ID, group string, partition int32) []byte {
	k := append([]byte{byStreamPrefix}, id[:]...)
	k = append(k, namePart(group)...)
	return binary.BigEndian.AppendUint32(k, uint32(partition))
}

// splitOffsetKey reads the group, the stream and the partition a committed
// position's key names.
func splitOffsetKey(key []byte) (group string, id domain.ID, partition int32, ok bool) {
	if len(key) < 1 || key[0] != offsetPrefix {
		return "", domain.ID{}, 0, false
	}
	var rest []byte
	if group, rest, ok = splitName(key[1:]); !ok || len(rest) != idLen+partitionLen {
		return "", domain.ID{}, 0, false
	}
	copy(id[:], rest[:idLen])
	return group, id, int32(binary.BigEndian.Uint32(rest[idLen:])), true
}

// splitByStreamKey reads the group and the partition a committed position's
// key names in the index by stream.
func splitByStreamKey(key []byte) (group string, partition int32, ok bool) {
	if len(key) < 1+idLen || key[0] != byStreamPrefix {
		return "", 0, false
	}
	var rest []byte
	if group, rest, ok = splitName(key[1+idLen:]); !ok || len(rest) != partitionLen {
		return "", 0, false
	}
	return group, int32(binary.BigEndian.Uint32(rest)), true
}

// userKey is where a credential is: the user's name, then the mechanism.
func userKey(name, mechanism string) []byte {
	return append(append([]byte{userPrefix}, namePart(name)...), mechanism...)
}

// splitUserKey reads the user and the mechanism a credential's key names.
func splitUserKey(key []byte) (name, mechanism string, ok bool) {
	if len(key) < 1 || key[0] != userPrefix {
		return "", "", false
	}
	var rest []byte
	if name, rest, ok = splitName(key[1:]); !ok {
		return "", "", false
	}
	return name, string(rest), true
}

// successor returns the first key after every key that starts with prefix.
func successor(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] != 0xff {
			return append(prefix[:i:i], prefix[i]+1)
		}
	}
	// Nothing sorts after a key of 0xff bytes alone. No prefix is one,
	// as every key starts with a letter.
	return append([]byte{}, prefix...)
}

// encodeStream writes a stream: its id, its partitions and when it was
// created.
func encodeStream(s domain.Stream) []byte {
	v := make([]byte, idLen+partitionLen+offsetLen)
	copy(v, s.ID[:])
	binary.BigEndian.PutUint32(v[idLen:], uint32(s.Partitions))
	binary.BigEndian.PutUint64(v[idLen+partitionLen:], uint64(s.CreatedAt.UnixMilli()))
	return v
}

// decodeStream reads a stream of the name it is kept under.
func decodeStream(v []byte, name string) (domain.Stream, error) {
	if len(v) != idLen+partitionLen+offsetLen {
		return domain.Stream{}, errors.New(errors.Unavailable, "the record of stream %q has %d bytes, not %d", name, len(v), idLen+partitionLen+offsetLen)
	}
	var id domain.ID
	copy(id[:], v)
	partitions := int32(binary.BigEndian.Uint32(v[idLen:]))
	createdAt := time.UnixMilli(int64(binary.BigEndian.Uint64(v[idLen+partitionLen:]))).UTC()
	return domain.Stream{ID: id, Name: name, Partitions: partitions, CreatedAt: createdAt}, nil
}

// encodeWatermarks writes where a partition's log starts and ends, and how
// much it holds.
func encodeWatermarks(w domain.Watermarks) []byte {
	v := make([]byte, 3*offsetLen)
	binary.BigEndian.PutUint64(v, uint64(w.LogStartOffset))
	binary.BigEndian.PutUint64(v[offsetLen:], uint64(w.LogEndOffset))
	binary.BigEndian.PutUint64(v[2*offsetLen:], uint64(w.SizeBytes))
	return v
}

// decodeWatermarks reads a partition's watermarks.
func decodeWatermarks(v []byte) (domain.Watermarks, error) {
	if len(v) != 3*offsetLen {
		return domain.Watermarks{}, errors.New(errors.Unavailable, "the watermarks of a partition have %d bytes, not %d", len(v), 3*offsetLen)
	}
	return domain.Watermarks{
		LogStartOffset: int64(binary.BigEndian.Uint64(v)),
		LogEndOffset:   int64(binary.BigEndian.Uint64(v[offsetLen:])),
		SizeBytes:      int64(binary.BigEndian.Uint64(v[2*offsetLen:])),
	}, nil
}

// encodeProducer writes what a partition remembers about an idempotent
// producer: the epoch and the sequence of its latest batch, and its last
// batches.
func encodeProducer(s *domain.ProducerState) []byte {
	const recentLen = 2*partitionLen + 2*offsetLen
	v := make([]byte, 6+len(s.Recent)*recentLen)
	binary.BigEndian.PutUint16(v, uint16(s.Epoch))
	binary.BigEndian.PutUint32(v[2:], uint32(s.LastSequence))
	for i, recent := range s.Recent {
		r := v[6+i*recentLen:]
		binary.BigEndian.PutUint32(r, uint32(recent.FirstSequence))
		binary.BigEndian.PutUint32(r[partitionLen:], uint32(recent.LastSequence))
		binary.BigEndian.PutUint64(r[2*partitionLen:], uint64(recent.BaseOffset))
		binary.BigEndian.PutUint64(r[2*partitionLen+offsetLen:], uint64(recent.LogEndOffset))
	}
	return v
}

// decodeProducer reads an idempotent producer's state.
func decodeProducer(v []byte, producer int64) (*domain.ProducerState, error) {
	const head = 6
	const recentLen = 2*partitionLen + 2*offsetLen
	if len(v) < head || (len(v)-head)%recentLen != 0 || (len(v)-head)/recentLen > domain.MaxRecentBatches {
		return nil, errors.New(errors.Unavailable, "the state of producer %d has %d bytes", producer, len(v))
	}
	s := &domain.ProducerState{
		Epoch:        int16(binary.BigEndian.Uint16(v)),
		LastSequence: int32(binary.BigEndian.Uint32(v[2:])),
		Recent:       make([]domain.RecentBatch, (len(v)-head)/recentLen),
	}
	for i := range s.Recent {
		r := v[head+i*recentLen:]
		s.Recent[i] = domain.RecentBatch{
			FirstSequence: int32(binary.BigEndian.Uint32(r)),
			LastSequence:  int32(binary.BigEndian.Uint32(r[partitionLen:])),
			BaseOffset:    int64(binary.BigEndian.Uint64(r[2*partitionLen:])),
			LogEndOffset:  int64(binary.BigEndian.Uint64(r[2*partitionLen+offsetLen:])),
		}
	}
	return s, nil
}

// encodeGroup writes a consumer group: its version, its protocol type, its
// state and the engine's description of it. No description is stored as an
// empty one, and the two read the same.
func encodeGroup(g store.GroupRecord) []byte {
	detail := g.Detail
	if detail == nil {
		detail = []byte{}
	}
	v := make([]byte, offsetLen, offsetLen+8+len(g.ProtocolType)+len(g.State)+len(detail))
	binary.BigEndian.PutUint64(v, uint64(g.Version))
	v = putString(v, g.ProtocolType)
	v = putString(v, g.State)
	return append(v, detail...)
}

// decodeGroup reads a consumer group of the name it is kept under. The
// description is a copy, as the caller keeps it.
func decodeGroup(v []byte, name string) (store.GroupRecord, error) {
	bad := errors.New(errors.Unavailable, "the record of consumer group %q", name)
	if len(v) < offsetLen {
		return store.GroupRecord{}, bad
	}
	g := store.GroupRecord{Name: name, Version: int64(binary.BigEndian.Uint64(v))}
	var rest []byte
	var ok bool
	if g.ProtocolType, rest, ok = splitName(v[offsetLen:]); !ok {
		return store.GroupRecord{}, bad
	}
	if g.State, rest, ok = splitName(rest); !ok {
		return store.GroupRecord{}, bad
	}
	g.Detail = bytes.Clone(rest)
	return g, nil
}

// encodeCommit writes a committed position: the offset, the epoch, when it
// was committed, and the group's note when it left one.
func encodeCommit(c store.CommittedOffset) []byte {
	v := make([]byte, offsetLen+partitionLen+offsetLen)
	binary.BigEndian.PutUint64(v, uint64(c.Offset))
	binary.BigEndian.PutUint32(v[offsetLen:], uint32(c.LeaderEpoch))
	binary.BigEndian.PutUint64(v[offsetLen+partitionLen:], uint64(c.CommittedAt.UnixMilli()))
	if c.Metadata == nil {
		return append(v, 0)
	}
	return putString(append(v, 1), *c.Metadata)
}

// decodeCommit reads a committed position.
func decodeCommit(v []byte) (store.CommittedOffset, error) {
	const head = offsetLen + partitionLen + offsetLen
	if len(v) < head+1 {
		return store.CommittedOffset{}, errors.New(errors.Unavailable, "a committed position has %d bytes", len(v))
	}
	c := store.CommittedOffset{
		Offset:      int64(binary.BigEndian.Uint64(v)),
		LeaderEpoch: int32(binary.BigEndian.Uint32(v[offsetLen:])),
		CommittedAt: time.UnixMilli(int64(binary.BigEndian.Uint64(v[offsetLen+partitionLen:]))).UTC(),
	}
	if v[head] == 0 {
		return c, nil
	}
	note, rest, ok := splitName(v[head+1:])
	if !ok || len(rest) > 0 {
		return store.CommittedOffset{}, errors.New(errors.Unavailable, "the note of a committed position")
	}
	c.Metadata = &note
	return c, nil
}

// putString appends a string by its length.
func putString(dst []byte, s string) []byte {
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(s)))
	return append(dst, s...)
}
