package riverstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/riverpondlabs/riverstream/store/sqlite"
)

// ProtocolKafka is the protocol a listener speaks to be a Kafka broker.
const ProtocolKafka = kafka.Name

// Config is how a broker is made. A zero field takes its default, which
// DefaultConfig names.
type Config struct {
	// Storage selects the backend. The default keeps everything in memory,
	// for as long as the broker runs.
	Storage Storage
	// ClusterID identifies the cluster to clients. By default the backend's
	// own record of it is used, which is made at the first start and kept
	// after. A storage holds one cluster: a config naming another id than
	// the one the storage keeps is refused.
	ClusterID string
	// NodeID is the broker's id, in metadata. The default is 1.
	NodeID int32
	// Engine configures the engine: the default partitions, the limits.
	Engine engine.Config
	// Kafka configures the protocol on every listener: the frame limits,
	// the timeouts. Each listener's own settings are its own.
	Kafka kafka.Config
	// Listeners are where clients reach the broker. The default is one
	// Kafka listener on 127.0.0.1:9092.
	Listeners []Listener
	// Admin is the operations endpoint: health, metrics and stats. The
	// default has none.
	Admin Admin
	// Observer is told of the connections the broker takes and of the
	// requests it answers. With none, the broker counts them itself, for
	// its operations endpoint.
	Observer protocol.Observer
	// Logger is where the broker logs. The default is slog.Default().
	Logger *slog.Logger
}

// Storage selects the storage backend.
type Storage struct {
	// URL names the backend by its scheme and configures it with the rest:
	// "sqlite:data/riverstream.db" keeps a file, and "memory://" keeps
	// everything in memory.
	URL string
}

// Admin is the operations endpoint.
type Admin struct {
	// Addr is the "host:port" the endpoint binds, with ":0" for a free
	// port. Empty has no endpoint.
	Addr string
}

// DefaultConfig is the config a broker is made with by default: everything
// in memory, and one Kafka listener on the loopback address.
func DefaultConfig() Config {
	return Config{
		Storage:   Storage{URL: "memory://"},
		NodeID:    1,
		Listeners: []Listener{{Name: ProtocolKafka, Protocol: ProtocolKafka, Addr: "127.0.0.1:9092"}},
	}
}

// DefaultRegistry is the storage backends a broker opens, by URL scheme:
// sqlite and memory.
func DefaultRegistry() *store.Registry {
	return defaultRegistry()
}

var defaultRegistry = sync.OnceValue(func() *store.Registry {
	r := store.NewRegistry()
	r.Register(sqlite.Scheme, sqlite.Factory)
	r.Register(mem.Scheme, mem.Factory)
	return r
})

// withDefaults returns the config with every zero field set to its default,
// and every listener named.
func (c Config) withDefaults() Config {
	if c.Storage.URL == "" {
		c.Storage.URL = DefaultConfig().Storage.URL
	}
	if c.NodeID == 0 {
		c.NodeID = 1
	}
	if len(c.Listeners) == 0 {
		c.Listeners = DefaultConfig().Listeners
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	c.Listeners = append([]Listener(nil), c.Listeners...)
	for i := range c.Listeners {
		if c.Listeners[i].Protocol == "" {
			c.Listeners[i].Protocol = ProtocolKafka
		}
		if c.Listeners[i].Name == "" {
			c.Listeners[i].Name = c.Listeners[i].Protocol
		}
	}
	return c
}

// Validate reports what is wrong with the config, if anything.
func (c Config) Validate() error {
	if c.Storage.URL == "" {
		return errors.New("riverstream: the storage names no URL")
	}
	if c.NodeID < 0 {
		return errors.New("riverstream: NodeID is negative")
	}
	if err := c.Engine.Validate(); err != nil {
		return err
	}
	if err := c.Kafka.Validate(); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, l := range c.Listeners {
		if seen[l.Name] {
			return fmt.Errorf("riverstream: two listeners are named %q", l.Name)
		}
		seen[l.Name] = true
		if l.Addr == "" {
			return fmt.Errorf("riverstream: listener %q names no address", l.Name)
		}
		if l.Protocol != ProtocolKafka {
			return fmt.Errorf("riverstream: listener %q speaks %q, where the broker speaks %q alone", l.Name, l.Protocol, ProtocolKafka)
		}
		if err := l.validate(); err != nil {
			return err
		}
	}
	return nil
}

// openStorage opens the backend the URL names and makes sure it can serve.
func (c Config) openStorage() (store.Store, error) {
	ctx := context.Background()
	backend, err := DefaultRegistry().Open(ctx, c.Storage.URL)
	if err != nil {
		return nil, fmt.Errorf("riverstream: the storage at %s: %w", c.Storage.URL, err)
	}
	if err := backend.Ping(ctx); err != nil {
		_ = backend.Close()
		return nil, fmt.Errorf("riverstream: the storage at %s cannot be reached: %w", c.Storage.URL, err)
	}
	return backend, nil
}

// clusterIDOf is the cluster id the broker presents as: the one the config
// names, which the storage then keeps; the one the storage already kept; or
// one made now, which it keeps from here on.
func clusterIDOf(ctx context.Context, backend store.Store, configured string) (string, error) {
	held, err := backend.MetaGet(ctx, store.MetaClusterID)
	if err != nil {
		return "", fmt.Errorf("riverstream: reading the cluster id: %w", err)
	}
	if held != "" && configured != "" && held != configured {
		return "", fmt.Errorf("riverstream: the storage is of cluster %s, and the config names %s: a storage holds one cluster", held, configured)
	}
	if held != "" {
		return held, nil
	}
	id := configured
	if id == "" {
		id = store.NewUUID()
	}
	if err := backend.MetaPut(ctx, store.MetaClusterID, id); err != nil {
		return "", fmt.Errorf("riverstream: keeping the cluster id: %w", err)
	}
	return id, nil
}
