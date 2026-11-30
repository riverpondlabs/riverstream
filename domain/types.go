// Package domain holds the broker's streaming vocabulary: streams, their
// partitions, offsets and the batches a log keeps. It depends on no backend,
// protocol or engine, so every layer can name the same thing without one
// depending on another's port.
package domain

import (
	"crypto/rand"
	"time"

	"github.com/riverpondlabs/riverstream/record"
)

// ID identifies a stream. It is fixed for the stream's lifetime, and a
// stream created later with the same name gets another one.
type ID [16]byte

// IsZero reports whether the ID is the zero value, which no stream has.
func (id ID) IsZero() bool {
	return id == ID{}
}

// String returns the ID in the form of a version 4 UUID, which is what it is.
func (id ID) String() string {
	return formatUUID(id)
}

// NewID returns a random ID.
func NewID() ID {
	var id ID
	_, _ = rand.Read(id[:]) // crypto/rand.Read cannot fail
	// Mark it as a random UUID, so that tools read it as one.
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return id
}

// NewUUID returns an id that no other call gave: a random version 4 UUID,
// in the form a stream's id takes.
func NewUUID() string {
	return formatUUID(NewID())
}

const hexDigits = "0123456789abcdef"

// formatUUID renders 16 bytes as 8-4-4-4-12 hex digits.
func formatUUID(id [16]byte) string {
	out := make([]byte, 0, 36)
	for i, b := range id {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hexDigits[b>>4], hexDigits[b&0x0f])
	}
	return string(out)
}

// Stream is a named, partitioned log. Its partitions are numbered from zero.
type Stream struct {
	// ID identifies the stream.
	ID ID
	// Name is the stream's name, unique among streams.
	Name string
	// Partitions is how many partitions the stream has.
	Partitions int32
	// CreatedAt is when the stream was created, in the backend's clock.
	CreatedAt time.Time
}

// NewStream is a stream to create.
type NewStream struct {
	// Name is the stream's name. The backend does not judge it; the engine
	// has already.
	Name string
	// Partitions is how many partitions to create. It must be positive.
	Partitions int32
	// Config holds the configuration entries to set on the stream. None
	// may be nil.
	Config map[string]string
}

// ConfigOpKind is a change to a configuration entry.
type ConfigOpKind uint8

// The changes a configuration entry can take.
const (
	// ConfigSet sets the entry to a value, replacing any it had.
	ConfigSet ConfigOpKind = iota + 1
	// ConfigDelete removes the entry.
	ConfigDelete
)

// ConfigOp is one change to a configuration entry: setting it, or removing
// it. A protocol's rules about entries, such as appending to a list, are
// applied by the engine, which reads the entry, works out its new value and
// sets it.
type ConfigOp struct {
	// Name is the entry's name.
	Name string
	// Op is the change to make.
	Op ConfigOpKind
	// Value is the value to set. It is ignored by ConfigDelete.
	Value string
}

// PartitionRef names one partition of a stream.
type PartitionRef struct {
	// Stream is the name of the stream.
	Stream string
	// Partition is the partition's number.
	Partition int32
}

// Watermarks bound a partition's log. Offsets are assigned from zero, and
// each record takes the next one.
type Watermarks struct {
	// LogStartOffset is the offset of the lowest record still in the log.
	LogStartOffset int64
	// LogEndOffset is the offset the next record will get. No record has
	// this offset or a higher one.
	LogEndOffset int64
	// SizeBytes is the encoded size of the records in the log.
	SizeBytes int64
}

// AppendResult reports what an append did.
type AppendResult struct {
	// BaseOffset is the offset the first appended record got. For a
	// duplicate, it is the offset the batch got when it was first appended.
	BaseOffset int64
	// LogStartOffset and LogEndOffset bound the log after the append. For
	// a duplicate, they bound the log as it is.
	LogStartOffset int64
	LogEndOffset   int64
	// Duplicate is set when an idempotent producer sent a batch it had
	// appended before. Nothing was appended.
	Duplicate bool
}

// ReadLimit bounds a read.
type ReadLimit struct {
	// MaxBytes is the largest encoded size the batches returned may add
	// up to.
	MaxBytes int
	// MinOneBatch makes Read return the first batch even when that batch
	// alone is larger than MaxBytes, so that a reader always makes
	// progress. Without it, no batch is returned in that case.
	MinOneBatch bool
}

// BatchExtent is where a batch reaches and how large it is, without its
// records. It is what a caller that works out what to read, or what to
// remove, needs of a batch; the records themselves are read after.
type BatchExtent struct {
	// First is the offset of the batch's first record, and Last of its last.
	First, Last int64
	// Size is the batch's encoded size in bytes.
	Size int
}

// PartitionData is what a read returns: a partition's watermarks and the
// batches read from it, as of one moment. The batches are the backend's own
// and must not be modified: a caller that needs to change one makes a copy
// with Clone.
type PartitionData struct {
	Watermarks
	// Batches are the batches read, in offset order.
	Batches []*record.Batch
}

// PartitionWatermark is a partition's watermarks, or why they cannot be
// told. It is what WatermarksMany returns for one partition.
type PartitionWatermark struct {
	Ref        PartitionRef
	Watermarks Watermarks
	Err        error
}
