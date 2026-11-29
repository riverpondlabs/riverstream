package kafka

import (
	"errors"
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
	// MaxFrameBytes is the largest request a connection may send, its
	// length prefix included. The default is 100 MiB, which is Kafka's.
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
	// Observer is told of the connections the server takes and of the
	// requests it answers. With none, nothing is told.
	Observer Observer
	// Logger is where the protocol logs. The default is slog.Default.
	Logger *slog.Logger
}

// Observer is told of what the server does, for a broker that keeps count.
// Every method is called from a connection's own goroutine, and must not
// hold it up: what is done with what is told is the observer's own affair.
type Observer interface {
	// ConnectionOpened says a connection was taken, and ConnectionClosed
	// that it is let go.
	ConnectionOpened()
	ConnectionClosed()
	// Request says a request was answered, by the API's name, with the
	// bytes of the request and of its answer. A producer that asks for no
	// answer is told of with none.
	Request(api string, requestBytes, responseBytes int)
}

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
	}
	return nil
}

// frameLimits are the limits on a connection's frames.
func (c Config) frameLimits(maxBytes int) protocol.FrameLimits {
	return protocol.FrameLimits{MaxBytes: maxBytes, IdleTimeout: c.IdleTimeout, Timeout: c.Timeout}
}
