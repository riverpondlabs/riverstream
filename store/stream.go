package store

import (
	"context"

	"github.com/riverpondlabs/riverstream/domain"
)

// StreamStore holds streams, their partitions and their configuration.
type StreamStore interface {
	// CreateStream creates a stream with its partitions and configuration.
	// It fails with errors.StreamExists if a stream with the name exists, and
	// with errors.InvalidPartitionCount if the number of partitions is not
	// positive.
	CreateStream(ctx context.Context, stream domain.NewStream) (domain.Stream, error)
	// DeleteStream removes a stream with everything the backend keeps for
	// it: its partitions, records, idempotent producer state, and the
	// positions every consumer group committed to its partitions. It fails
	// with errors.UnknownStream if there is no such stream.
	DeleteStream(ctx context.Context, name string) error
	// GetStream returns the stream, or errors.UnknownStream.
	GetStream(ctx context.Context, name string) (domain.Stream, error)
	// GetStreamByID returns the stream with the ID, or errors.UnknownStream.
	GetStreamByID(ctx context.Context, id domain.ID) (domain.Stream, error)
	// ListStreams returns the named streams in the order asked for, each
	// once, leaving out those that do not exist. With no names it returns
	// every stream.
	ListStreams(ctx context.Context, names []string) ([]domain.Stream, error)
	// GetStreamConfig returns the configuration entries set on the stream,
	// and only those: defaults are the engine's business. It fails with
	// errors.UnknownStream.
	GetStreamConfig(ctx context.Context, name string) (map[string]string, error)
	// AlterStreamConfig applies the changes to the stream's configuration
	// in order, and returns the configuration as it is afterwards. It
	// fails with errors.UnknownStream. A change that names no Op is ignored.
	AlterStreamConfig(ctx context.Context, name string, ops []domain.ConfigOp) (map[string]string, error)
}
