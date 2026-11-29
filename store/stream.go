package store

import (
	"context"
	"crypto/rand"
	"time"
)

// StreamID identifies a stream. It is fixed for the stream's lifetime, and a
// stream created later with the same name gets another one.
type StreamID [16]byte

// IsZero reports whether the ID is the zero value, which no stream has.
func (id StreamID) IsZero() bool {
	return id == StreamID{}
}

// String returns the ID in the form of a version 4 UUID, which is what it is.
func (id StreamID) String() string {
	return formatUUID(id)
}

// NewStreamID returns a random ID.
func NewStreamID() StreamID {
	var id StreamID
	_, _ = rand.Read(id[:]) // crypto/rand.Read cannot fail
	// Mark it as a random UUID, so that tools read it as one.
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return id
}

// NewUUID returns an id that no other call gave: a random version 4 UUID,
// in the form a stream's id takes.
func NewUUID() string {
	return formatUUID(NewStreamID())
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
	ID StreamID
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

// StreamStore holds streams, their partitions and their configuration.
type StreamStore interface {
	// CreateStream creates a stream with its partitions and configuration.
	// It fails with errors.StreamExists if a stream with the name exists, and
	// with errors.InvalidPartitionCount if the number of partitions is not
	// positive.
	CreateStream(ctx context.Context, stream NewStream) (Stream, error)
	// DeleteStream removes a stream with everything the backend keeps for
	// it: its partitions, records, idempotent producer state, and the
	// positions every consumer group committed to its partitions. It fails
	// with errors.UnknownStream if there is no such stream.
	DeleteStream(ctx context.Context, name string) error
	// GetStream returns the stream, or errors.UnknownStream.
	GetStream(ctx context.Context, name string) (Stream, error)
	// GetStreamByID returns the stream with the ID, or errors.UnknownStream.
	GetStreamByID(ctx context.Context, id StreamID) (Stream, error)
	// ListStreams returns the named streams in the order asked for, each
	// once, leaving out those that do not exist. With no names it returns
	// every stream.
	ListStreams(ctx context.Context, names []string) ([]Stream, error)
	// GetStreamConfig returns the configuration entries set on the stream,
	// and only those: defaults are the engine's business. It fails with
	// errors.UnknownStream.
	GetStreamConfig(ctx context.Context, name string) (map[string]string, error)
	// AlterStreamConfig applies the changes to the stream's configuration
	// in order, and returns the configuration as it is afterwards. It
	// fails with errors.UnknownStream. A change that names no Op is ignored.
	AlterStreamConfig(ctx context.Context, name string, ops []ConfigOp) (map[string]string, error)
}
