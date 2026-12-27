package riverstream

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/riverpondlabs/riverstream/store/pebble"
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
	// NodeID is the broker's id, in metadata. The default is 1. A nil id
	// takes the default; a pointer to 0 names broker 0, which Kafka allows.
	NodeID *int32
	// Engine configures the engine: the default partitions, the limits.
	Engine engine.Config
	// Kafka configures the protocol on every listener that speaks it: the
	// frame limits, the timeouts. Each listener's own settings are its own.
	Kafka kafka.Config
	// Protocols are the protocols a listener may speak, by name. The
	// Kafka protocol is always there, and a name here adds another or
	// replaces it.
	Protocols map[string]ProtocolFactory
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

// Storage selects the storage backend. One of URL or Open names it.
type Storage struct {
	// URL names the backend by its scheme and configures it with the rest:
	// "sqlite:data/riverstream.db" keeps a file, "pebble:data/riverstream"
	// keeps a directory made for larger logs, and "memory://" keeps
	// everything in memory.
	URL string
	// Open opens a backend directly, for a caller that has one already or
	// makes one its own way. It takes precedence over URL and Registry.
	Open func(context.Context) (store.Store, error)
	// Registry maps URL schemes to their backends. With none, the broker's
	// default registry is used.
	Registry *store.Registry
}

// ProtocolFactory makes a protocol's server for a listener. A caller that
// speaks another protocol names one in Config.Protocols; the Kafka one is
// the broker's own and needs no entry.
type ProtocolFactory func(ProtocolDeps) (protocol.Server, error)

// ProtocolDeps is what a protocol is made with. A factory reads the settings
// of its listener and the engine over the storage, and returns a server that
// speaks its protocol on every connection the listener takes.
type ProtocolDeps struct {
	// Listener is the listener the protocol is served on, with its own
	// settings.
	Listener Listener
	// NodeID and ClusterID identify the broker in the protocol's answers.
	NodeID    int32
	ClusterID string
	// Engine is the streaming semantics of the broker.
	Engine *engine.Engine
	// Store is the backend the engine runs over.
	Store store.Store
	// Logger is where the protocol logs.
	Logger *slog.Logger
	// Observer is told of what the protocol does, when there is one.
	Observer protocol.Observer
}

// Admin is the operations endpoint.
type Admin struct {
	// Addr is the "host:port" the endpoint binds, with ":0" for a free
	// port. Empty has no endpoint.
	Addr string
	// Token, when set, is required of every request, as
	// "Authorization: Bearer TOKEN" or "X-Admin-Token: TOKEN". Empty
	// leaves the endpoint open, which a listener on another host should
	// not be.
	Token string
}

// DefaultConfig is the config a broker is made with by default: everything
// in memory, and one Kafka listener on the loopback address.
func DefaultConfig() Config {
	nodeID := int32(defaultNodeID)
	return Config{
		Storage:   Storage{URL: "memory://"},
		NodeID:    &nodeID,
		Listeners: []Listener{{Name: ProtocolKafka, Protocol: ProtocolKafka, Addr: "127.0.0.1:9092", MaxConnections: DefaultMaxConnections}},
	}
}

// defaultNodeID is the broker id a config that names none takes.
const defaultNodeID = 1

// DefaultMaxConnections is how many connections may be open at once over a
// listener that names no limit, so that one client cannot open connections
// without end.
const DefaultMaxConnections = 1000

// DefaultRegistry is the storage backends a broker opens, by URL scheme:
// sqlite, pebble and memory.
func DefaultRegistry() *store.Registry {
	return defaultRegistry()
}

var defaultRegistry = sync.OnceValue(func() *store.Registry {
	r := store.NewRegistry()
	r.Register(sqlite.Scheme, sqlite.Factory)
	r.Register(pebble.Scheme, pebble.Factory)
	r.Register(mem.Scheme, mem.Factory)
	return r
})

// withDefaults returns the config with every zero field set to its default,
// and every listener named.
func (c Config) withDefaults() Config {
	if c.Storage.URL == "" && c.Storage.Open == nil {
		c.Storage.URL = DefaultConfig().Storage.URL
	}
	if c.NodeID == nil {
		c.NodeID = new(int32(defaultNodeID))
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

// nodeID is the broker's id, with the default filled in.
func (c Config) nodeID() int32 {
	if c.NodeID == nil {
		return defaultNodeID
	}
	return *c.NodeID
}

// Validate reports what is wrong with the config, if anything.
func (c Config) Validate() error {
	if c.Storage.URL == "" && c.Storage.Open == nil {
		return errors.New("riverstream: the storage names no URL and no opener")
	}
	if c.NodeID != nil && *c.NodeID < 0 {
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
		if factory, ok := c.protocolFactory(l.Protocol); !ok || factory == nil {
			return fmt.Errorf("riverstream: listener %q speaks %q, which no protocol serves", l.Name, l.Protocol)
		}
		if err := l.validate(); err != nil {
			return err
		}
	}
	return nil
}

// protocolFactory returns the factory that serves the protocol, or reports
// that there is none. Kafka is always there; a caller may replace it in
// Config.Protocols.
func (c Config) protocolFactory(name string) (ProtocolFactory, bool) {
	if factory, ok := c.Protocols[name]; ok {
		return factory, true
	}
	if name == ProtocolKafka {
		return c.kafkaFactory, true
	}
	return nil, false
}

// kafkaFactory is the broker's own Kafka protocol, configured by Config.
func (c Config) kafkaFactory(deps ProtocolDeps) (protocol.Server, error) {
	cfg := c.Kafka
	cfg.NodeID, cfg.ClusterID = deps.NodeID, deps.ClusterID
	cfg.AdvertisedListener = deps.Listener.Advertised
	cfg.Observer, cfg.Logger = deps.Observer, deps.Logger
	cfg.AdminPrincipals = deps.Listener.AdminPrincipals
	if deps.Listener.Auth != nil {
		authCfg := *deps.Listener.Auth
		authCfg.Credentials, _ = store.AsPrincipalStore(deps.Store)
		authenticator, err := auth.New(authCfg)
		if err != nil {
			return nil, fmt.Errorf("riverstream: listener %q: %w", deps.Listener.Name, err)
		}
		cfg.Auth = authenticator
		if deps.Listener.TLS == nil {
			if slices.Contains(authenticator.Mechanisms(), auth.Plain) {
				if deps.Logger != nil {
					deps.Logger.Warn("a plaintext listener offers PLAIN SASL", "listener", deps.Listener.Name)
				}
			}
		}
	}
	server, err := kafka.New(cfg, deps.Engine)
	if err != nil {
		return nil, fmt.Errorf("riverstream: listener %q: %w", deps.Listener.Name, err)
	}
	return server, nil
}

// openStorage opens the backend the config names, and makes sure it can
// serve.
func (c Config) openStorage() (store.Store, error) {
	ctx := context.Background()
	var backend store.Store
	var err error
	switch {
	case c.Storage.Open != nil:
		backend, err = c.Storage.Open(ctx)
	case c.Storage.Registry != nil:
		backend, err = c.Storage.Registry.Open(ctx, c.Storage.URL)
	default:
		backend, err = DefaultRegistry().Open(ctx, c.Storage.URL)
	}
	if err != nil {
		name := c.Storage.URL
		if name == "" {
			name = "the opened storage"
		}
		return nil, fmt.Errorf("riverstream: the storage at %s: %w", name, err)
	}
	if backend == nil {
		return nil, errors.New("riverstream: the storage opener returned no backend")
	}
	if err := backend.Ping(ctx); err != nil {
		_ = backend.Close()
		name := c.Storage.URL
		if name == "" {
			name = "the opened storage"
		}
		return nil, fmt.Errorf("riverstream: the storage at %s cannot be reached: %w", name, err)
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
		id = domain.NewUUID()
	}
	if err := backend.MetaPut(ctx, store.MetaClusterID, id); err != nil {
		return "", fmt.Errorf("riverstream: keeping the cluster id: %w", err)
	}
	return id, nil
}
