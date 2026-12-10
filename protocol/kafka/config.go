package kafka

import (
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/protocol"
)

// Name is the protocol's name, as a listener names the protocol it serves.
const Name = "kafka"

// Kafka's limits on a connection, which are the protocol's defaults.
const (
	kafkaMaxFrameBytes        = 100 << 20        // socket.request.max.bytes
	kafkaPreAuthMaxFrameBytes = 512 << 10        // sasl.server.max.receive.size
	kafkaConnectionIdle       = 10 * time.Minute // connections.max.idle.ms
	kafkaIOIdle               = 30 * time.Second // connections.max.idle.ms applies per request
	kafkaDefaultNodeID        = int32(1)
)

// The newest Produce and Fetch versions the broker answers, which a config
// may not name a minimum past. A producer may not name a topic by its id,
// which came with version 13, and a fetch may not either: neither is
// answered past version 12.
const (
	maxProduceVersion = 12
	maxFetchVersion   = 12
)

// Config is how the Kafka protocol is served. A zero field takes its default.
type Config struct {
	// NodeID is the broker's id in the cluster. The cluster has the one
	// broker, which leads every partition. The default is 1.
	NodeID int32
	// ClusterID identifies the cluster, in metadata. The broker gives it
	// the backend's.
	ClusterID string
	// AdvertisedListener is the "host:port" clients reach the broker at,
	// which is what metadata hands out. It is for a broker behind a
	// address other than the one it listens on. By default the address a
	// request comes in on is given.
	AdvertisedListener string
	// MaxFrameBytes is the largest request a connection may send, not
	// counting its four-byte length prefix. The default is 100 MiB, which
	// is Kafka's.
	MaxFrameBytes int
	// PreAuthMaxFrameBytes is the largest request until a connection has
	// authenticated, so that a stranger cannot have a large one read.
	// The default is 512 KiB, which is Kafka's.
	PreAuthMaxFrameBytes int
	// IdleTimeout is how long a connection may go without a request
	// before it is closed. The default is 10 minutes, which is Kafka's.
	IdleTimeout time.Duration
	// Timeout is how long any one read or write of a frame's bytes may
	// take. The default is 30 seconds.
	Timeout time.Duration
	// Auth authenticates the connections. With none, anyone may use the
	// broker.
	Auth auth.Authenticator
	// MinProduceVersion is the oldest Produce version the broker answers,
	// for a deployment whose clients are older than the record batch
	// format the versions before 3 send. The zero is the oldest there is;
	// the newest is maxProduceVersion.
	MinProduceVersion int16
	// MinFetchVersion is the oldest Fetch version the broker answers. The
	// versions before 4 are answered with the message sets a consumer of
	// them reads. The zero is the oldest there is; the newest is
	// maxFetchVersion.
	MinFetchVersion int16
	// AdminPrincipals are the authenticated users allowed to administer
	// the broker over the protocol. With authentication off, everyone is;
	// with it on and none named, no one is.
	AdminPrincipals []string
	// Observer is told of the connections the server takes and of the
	// requests it answers. With none, nothing is told.
	Observer Observer
	// Logger is where the protocol logs. The default is slog.Default.
	Logger *slog.Logger
}

// Observer is told of what the server does, for a broker that keeps count.
// It is the protocol package's Observer, so that one observer counts every
// protocol a broker serves.
type Observer = protocol.Observer

// withDefaults returns the config with every zero field set to its default.
func (c Config) withDefaults() Config {
	if c.NodeID == 0 {
		c.NodeID = kafkaDefaultNodeID
	}
	if c.MaxFrameBytes == 0 {
		c.MaxFrameBytes = kafkaMaxFrameBytes
	}
	if c.PreAuthMaxFrameBytes == 0 {
		c.PreAuthMaxFrameBytes = kafkaPreAuthMaxFrameBytes
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = kafkaConnectionIdle
	}
	if c.Timeout == 0 {
		c.Timeout = kafkaIOIdle
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Validate reports what is wrong with the config, if anything.
func (c Config) Validate() error {
	switch {
	case c.NodeID < 0:
		return errors.New("kafka: NodeID is negative")
	case c.MaxFrameBytes < 0, c.PreAuthMaxFrameBytes < 0, c.IdleTimeout < 0, c.Timeout < 0:
		return errors.New("kafka: a limit is negative")
	case c.PreAuthMaxFrameBytes > c.MaxFrameBytes:
		return errors.New("kafka: PreAuthMaxFrameBytes is above MaxFrameBytes")
	case c.MinProduceVersion < 0 || c.MinProduceVersion > maxProduceVersion:
		return fmt.Errorf("kafka: MinProduceVersion is %d, where the broker answers 0 to %d", c.MinProduceVersion, maxProduceVersion)
	case c.MinFetchVersion < 0 || c.MinFetchVersion > maxFetchVersion:
		return fmt.Errorf("kafka: MinFetchVersion is %d, where the broker answers 0 to %d", c.MinFetchVersion, maxFetchVersion)
	}
	return nil
}

// frameLimits are the limits on a connection's frames.
func (c Config) frameLimits(maxBytes int) protocol.FrameLimits {
	return protocol.FrameLimits{MaxBytes: maxBytes, IdleTimeout: c.IdleTimeout, Timeout: c.Timeout}
}
