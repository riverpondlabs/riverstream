package kafka

import (
	"context"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

// The Kafka protocol depends on the engine through the roles it uses, not on
// the engine's whole surface. Each interface is declared here, by the
// consumer, so that a test can hand the server a stand-in for one role and a
// second protocol adapter can be written against the same view.
//
// Every method answers as the engine does: a result that has an error for
// one partition reports it in that partition's place and is not an error of
// its own.
type recordAPI interface {
	Produce(ctx context.Context, req engine.ProduceRequest) []engine.StreamResult
	Fetch(ctx context.Context, req engine.FetchRequest) *engine.Fetched
	ListOffsets(ctx context.Context, stream string, offsets []engine.ListOffset) []engine.ListOffsetResult
	DeleteRecords(ctx context.Context, stream string, partitions []engine.DeleteRecordsPartition) []engine.DeleteRecordsResult
	InitProducerID(ctx context.Context) (id int64, epoch int16, err error)
}

type streamAPI interface {
	CreateStream(ctx context.Context, req engine.CreateStreamRequest) (domain.Stream, error)
	DeleteStream(ctx context.Context, name string) error
	GetStream(ctx context.Context, name string) (domain.Stream, error)
	GetStreamByID(ctx context.Context, id domain.ID) (domain.Stream, error)
	ListStreams(ctx context.Context, names []string) ([]domain.Stream, error)
	EnsureStreams(ctx context.Context, names []string) ([]domain.Stream, error)
	StreamConfig(ctx context.Context, name string) (map[string]string, error)
	AlterStreamConfig(ctx context.Context, name string, ops []domain.ConfigOp) (map[string]string, error)
	ValidateStreamConfig(config map[string]string) error
	PartitionSizes(ctx context.Context, stream string, partitions []int32) []engine.PartitionSize
	DefaultPartitions() int32
	AutoCreateStreams() bool
	MaxMessageBytes() int
	Retention() time.Duration
	TimestampType() record.TimestampType
	MaxTimestampSkew() time.Duration
	MaxTimestampLag() time.Duration
}

type adminAPI interface {
	// Principals is the users the storage keeps, when it keeps any. The
	// protocol administers them over the wire (KIP-554).
	Principals() (store.PrincipalStore, bool)
	// StorageLocation is where the storage keeps its data, when it can say.
	// The protocol answers DescribeLogDirs with it.
	StorageLocation() (store.Location, bool)
}

// engineAPI is the whole of what the Kafka protocol needs, composed of the
// roles above and the consumer group coordinator.
type engineAPI interface {
	recordAPI
	streamAPI
	adminAPI
	// GroupCoordinator runs the consumer groups. It is an interface of its
	// own so that the protocol does not depend on the coordinator's
	// concrete type.
	GroupCoordinator() engine.GroupCoordinator
}

// The engine the broker runs is the engine the protocol is written against.
var _ engineAPI = (*engine.Engine)(nil)
