package kafka

import (
	"context"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/engine/coordinator"
	"github.com/riverpondlabs/riverstream/store"
)

// engineAPI is what the Kafka protocol needs of an engine. It is declared
// here, by the protocol that consumes it, so that the protocol depends on
// what it uses and not on the engine's whole surface: a test can hand the
// server a stand-in, and a second protocol adapter can be written against
// the same narrow a view of the engine.
//
// Every method answers as the engine does: a result that has an error for
// one partition reports it in that partition's place and is not an error of
// its own.
type engineAPI interface {
	Config() engine.Config

	Produce(ctx context.Context, req engine.ProduceRequest) []engine.StreamResult
	Fetch(ctx context.Context, req engine.FetchRequest) []engine.FetchedStream
	ListOffsets(ctx context.Context, stream string, offsets []engine.ListOffset) []engine.ListOffsetResult
	DeleteRecords(ctx context.Context, stream string, partitions []engine.DeleteRecordsPartition) []engine.DeleteRecordsResult
	InitProducerID(ctx context.Context) (id int64, epoch int16, err error)

	CreateStream(ctx context.Context, req engine.CreateStreamRequest) (store.Stream, error)
	DeleteStream(ctx context.Context, name string) error
	GetStream(ctx context.Context, name string) (store.Stream, error)
	GetStreamByID(ctx context.Context, id store.StreamID) (store.Stream, error)
	ListStreams(ctx context.Context, names []string) ([]store.Stream, error)
	EnsureStreams(ctx context.Context, names []string) ([]store.Stream, error)
	StreamConfig(ctx context.Context, name string) (map[string]string, error)
	AlterStreamConfig(ctx context.Context, name string, ops []store.ConfigOp) (map[string]string, error)
	ValidateStreamConfig(config map[string]string) error
	PartitionSizes(ctx context.Context, stream string, partitions []int32) []engine.PartitionSize

	// Principals is the users the storage keeps, when it keeps any. The
	// protocol administers them over the wire (KIP-554).
	Principals() (store.PrincipalStore, bool)
	// StorageLocation is where the storage keeps its data, when it can say.
	// The protocol answers DescribeLogDirs with it.
	StorageLocation() (store.Location, bool)

	// Coordinator runs the consumer groups. It is the concrete coordinator
	// rather than an interface of its own: the group protocol is a part of
	// the engine and not a backend to be swapped, and returning it as it is
	// saves a second interface to keep in step with it.
	Coordinator() *coordinator.Coordinator
}

// The engine the broker runs is the engine the protocol is written against.
var _ engineAPI = (*engine.Engine)(nil)
