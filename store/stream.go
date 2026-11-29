package store

import (
	"context"

	"github.com/riverpondlabs/riverstream/domain"
)

// The streaming vocabulary lives in package stream, so that a protocol or an
// engine can name a stream without depending on a storage port. These names
// stay here, as aliases, for callers that knew the storage package first.

// StreamID identifies a domain.
type StreamID = domain.ID

// Stream is a named, partitioned log.
type Stream = domain.Stream

// NewStream is a stream to create.
type NewStream = domain.NewStream

// ConfigOpKind is a change to a configuration entry.
type ConfigOpKind = domain.ConfigOpKind

// The changes a configuration entry can take.
const (
	ConfigSet    = domain.ConfigSet
	ConfigDelete = domain.ConfigDelete
)

// ConfigOp is one change to a configuration entry.
type ConfigOp = domain.ConfigOp

// NewStreamID returns a random stream ID.
func NewStreamID() StreamID { return domain.NewID() }

// NewUUID returns an id that no other call gave.
func NewUUID() string { return domain.NewUUID() }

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
	// with errors.UnknownStream if there is no such domain.
	DeleteStream(ctx context.Context, name string) error
	// GetStream returns the stream, or errors.UnknownStream.
	GetStream(ctx context.Context, name string) (Stream, error)
	// GetStreamByID returns the stream with the ID, or errors.UnknownStream.
	GetStreamByID(ctx context.Context, id StreamID) (Stream, error)
	// ListStreams returns the named streams in the order asked for, each
	// once, leaving out those that do not exist. With no names it returns
	// every domain.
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
