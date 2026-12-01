package riverstream

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/internal/metrics"
	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"github.com/riverpondlabs/riverstream/store"
)

// Broker is a broker that New made: a storage backend, the engine over it,
// and a listener bound for every protocol it speaks. Run serves it.
//
// The listeners are bound when the broker is made, so that a client may be
// told where to reach the broker before it is served. Run serves until the
// context it was given ends or Close is called, letting the connections
// drain; Close then releases the storage, and is what a broker is finished
// with.
type Broker struct {
	cfg       Config
	store     store.Store
	engine    *engine.Engine
	metrics   *metrics.Registry
	clusterID string
	logger    *slog.Logger

	// listeners are the listeners bound, each with the server serving it.
	listeners []*boundListener
	// admin is the operations endpoint's listener, and http its server,
	// when there is an endpoint.
	admin net.Listener
	http  *http.Server

	// serveCtx is what the servers serve under. It ends when the broker
	// stops, by the context Run was given or by Close.
	serveCtx context.Context
	stop     context.CancelFunc
	// serveErr carries the first failure of a listener or of the
	// operations endpoint to Run, which returns it rather than an
	// unexplained stop.
	serveErr chan error
	// mu guards the launching of the servers, so that a stop never finds
	// them half launched.
	mu      sync.Mutex
	serving sync.WaitGroup
	// ran says Run has served the broker, which it does once.
	ran atomic.Bool

	closeOnce sync.Once
	closeErr  error
}

// boundListener is a listener the broker has bound, with the server that
// serves it.
type boundListener struct {
	cfg    Listener
	net    net.Listener
	server protocol.Server
	// tls is the TLS configuration the connections are wrapped in before
	// the protocol reads one of them, or nil for a plain listener.
	tls *tls.Config
	// addr is where a client on this machine reaches the listener.
	addr string
}

// New makes a broker over the storage, and binds its listeners. It fails
// for a config it cannot serve, for a storage it cannot open, and for an
// address it cannot bind, leaving nothing half-made.
func New(cfg Config) (*Broker, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	backend, err := cfg.openStorage()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Broker{
		cfg:      cfg,
		store:    backend,
		metrics:  metrics.New(),
		logger:   cfg.Logger,
		serveCtx: ctx,
		stop:     cancel,
		serveErr: make(chan error, 1),
	}
	// Whatever is made from here on is released if the rest cannot be.
	failed := true
	defer func() {
		if failed {
			b.releaseListeners()
			cancel()
			_ = backend.Close()
		}
	}()
	clusterID, err := clusterIDOf(ctx, backend, cfg.ClusterID)
	if err != nil {
		return nil, err
	}
	b.clusterID = clusterID
	e, err := engine.New(cfg.Engine, backend)
	if err != nil {
		return nil, err
	}
	b.engine = e

	// Everything that could not be served is refused before anything is
	// bound.
	principals := store.CapabilitiesOf(backend).Principals
	for _, l := range cfg.Listeners {
		if l.Auth != nil && !principals {
			return nil, fmt.Errorf("riverstream: listener %q authenticates, and the storage keeps no credentials", l.Name)
		}
	}
	for _, l := range cfg.Listeners {
		bound, err := b.bind(l)
		if err != nil {
			return nil, err
		}
		b.listeners = append(b.listeners, bound)
	}
	if cfg.Admin.Addr != "" {
		l, err := net.Listen("tcp", cfg.Admin.Addr)
		if err != nil {
			return nil, fmt.Errorf("riverstream: the operations endpoint at %s: %w", cfg.Admin.Addr, err)
		}
		b.admin = l
		b.http = &http.Server{
			Handler:           b.adminHandler(),
			ReadHeaderTimeout: 10 * time.Second,
			ReadTimeout:       30 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       2 * time.Minute,
		}
		// An operations endpoint that is not on the loopback and
		// needs no token is open to whoever can reach it.
		if cfg.Admin.Token == "" && !loopbackAddr(cfg.Admin.Addr) {
			b.logger.Warn("the operations endpoint is reachable from another host and asks for no token", "addr", cfg.Admin.Addr)
		}
	}
	failed = false
	return b, nil
}

// releaseListeners closes the listeners bound so far, when New fails.
func (b *Broker) releaseListeners() {
	for _, l := range b.listeners {
		_ = l.net.Close()
	}
	if b.admin != nil {
		_ = b.admin.Close()
	}
}

// bind binds the listener and makes the server serving it.
func (b *Broker) bind(l Listener) (*boundListener, error) {
	netListener, err := net.Listen("tcp", l.Addr)
	if err != nil {
		return nil, fmt.Errorf("riverstream: listener %q at %s: %w", l.Name, l.Addr, err)
	}
	server, tlsCfg, err := b.protocolServer(l)
	if err != nil {
		_ = netListener.Close()
		return nil, err
	}
	return &boundListener{cfg: l, net: netListener, server: server, tls: tlsCfg, addr: reachableAddr(l, netListener.Addr())}, nil
}

// protocolServer is the protocol the listener speaks, as served on it. The
// TLS configuration is the listener's, applied to each connection before the
// protocol reads one of it.
func (b *Broker) protocolServer(l Listener) (protocol.Server, *tls.Config, error) {
	factory, ok := b.cfg.protocolFactory(l.Protocol)
	if !ok || factory == nil {
		return nil, nil, fmt.Errorf("riverstream: listener %q speaks %q, which no protocol serves", l.Name, l.Protocol)
	}
	// A caller that keeps count of its own is told; with none, the broker
	// counts for its operations endpoint.
	observer := protocol.Observer(b.metrics)
	if b.cfg.Observer != nil {
		observer = b.cfg.Observer
	}
	server, err := factory(ProtocolDeps{
		Listener:  l,
		NodeID:    b.cfg.nodeID(),
		ClusterID: b.clusterID,
		Engine:    b.engine,
		Store:     b.store,
		Logger:    b.logger,
		Observer:  observer,
	})
	if err != nil {
		return nil, nil, err
	}
	var tlsCfg *tls.Config
	if l.TLS != nil {
		tlsCfg, err = l.TLS.tlsConfig()
		if err != nil {
			return nil, nil, fmt.Errorf("riverstream: listener %q: %w", l.Name, err)
		}
	}
	return server, tlsCfg, nil
}

// reachableAddr is where a client on this machine reaches the listener:
// what it advertises, or, failing that, what it bound, with a bind to every
// address told as one to the loopback.
func reachableAddr(l Listener, bound net.Addr) string {
	if l.Advertised != "" {
		return l.Advertised
	}
	host, port, err := net.SplitHostPort(bound.String())
	if err != nil {
		return bound.String()
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

// Config is the broker's config, with its defaults filled in.
func (b *Broker) Config() Config { return b.cfg }

// ClusterID is the id the broker presents as.
func (b *Broker) ClusterID() string { return b.clusterID }

// Engine is the broker's engine, for a caller that does in process what a
// client does over the wire.
func (b *Broker) Engine() *engine.Engine { return b.engine }

// Store is the broker's storage backend.
func (b *Broker) Store() store.Store { return b.store }

// Addr is where a client on this machine reaches the listener named, and
// whether there is one.
func (b *Broker) Addr(name string) (string, bool) {
	for _, l := range b.listeners {
		if l.cfg.Name == name {
			return l.addr, true
		}
	}
	return "", false
}

// KafkaAddr is where a client on this machine reaches the first Kafka
// listener.
func (b *Broker) KafkaAddr() string {
	for _, l := range b.listeners {
		if l.cfg.Protocol == ProtocolKafka {
			return l.addr
		}
	}
	return ""
}

// AdminAddr is where the operations endpoint is, and "" when there is none.
func (b *Broker) AdminAddr() string {
	if b.admin == nil {
		return ""
	}
	return reachableAddr(Listener{}, b.admin.Addr())
}

// Run serves the broker until the context ends or Close is called. It
// returns nil when either does, once the connections have been let go.
//
// Run serves a broker once: a broker that stopped is not served again.
func (b *Broker) Run(ctx context.Context) error {
	if !b.ran.CompareAndSwap(false, true) {
		return errors.New("riverstream: Run serves a broker once")
	}
	// The servers are launched under the lock, so that a stop never finds
	// them half launched: a broker closed before it was ever run launches
	// none.
	b.mu.Lock()
	serving := b.serveCtx.Err() == nil
	if serving {
		for _, l := range b.listeners {
			b.serving.Add(1)
			go b.serveListener(l)
		}
		if b.admin != nil {
			b.serving.Add(1)
			go b.serveAdmin()
		}
		b.serving.Add(1)
		go func() {
			defer b.serving.Done()
			_ = b.engine.RunMaintenance(b.serveCtx)
		}()
		b.serving.Add(1)
		go func() {
			defer b.serving.Done()
			_ = b.engine.RunVacuum(b.serveCtx)
		}()
	}
	b.mu.Unlock()
	if !serving {
		return nil
	}

	select {
	case <-ctx.Done():
	case <-b.serveCtx.Done():
	case err := <-b.serveErr:
		b.stopServing()
		b.serving.Wait()
		return err
	}
	b.stopServing()
	b.serving.Wait()
	select {
	case err := <-b.serveErr:
		return err
	default:
		return nil
	}
}

// reportServeErr keeps the first failure of a server and stops the rest, so
// that Run can return it rather than an unexplained stop.
func (b *Broker) reportServeErr(err error) {
	select {
	case b.serveErr <- err:
	default:
	}
	b.stopServing()
}

// serveListener serves a listener until it is stopped.
func (b *Broker) serveListener(l *boundListener) {
	defer b.serving.Done()
	cfg := protocol.ServeConfig{
		MaxConnections: l.cfg.MaxConnections,
		DrainFor:       l.cfg.DrainFor,
		Cut:            b.engine.Close,
		OnPanic: func(recovered any) {
			b.logger.Error("a connection panicked, and was closed", "listener", l.cfg.Name, "panic", recovered)
		},
	}
	if l.tls != nil {
		// The handshake is the connection's own: one client that
		// cannot make it holds up no other, and the protocol reads
		// nothing until it is made.
		timeout := b.cfg.Kafka.Timeout
		if configured, ok := l.server.(interface{ Config() kafka.Config }); ok {
			timeout = configured.Config().Timeout
		}
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		cfg.Prepare = func(ctx context.Context, conn net.Conn) (net.Conn, error) {
			tlsConn := tls.Server(conn, l.tls)
			_ = conn.SetDeadline(time.Now().Add(timeout))
			if err := tlsConn.HandshakeContext(ctx); err != nil {
				return nil, err
			}
			_ = conn.SetDeadline(time.Time{})
			return tlsConn, nil
		}
	}
	err := protocol.Serve(b.serveCtx, l.net, l.server, cfg)
	switch {
	case err == nil:
		b.logger.Debug("listener stopped", "listener", l.cfg.Name)
	case b.serveCtx.Err() != nil:
		b.logger.Debug("listener stopped with the broker", "listener", l.cfg.Name, "err", err)
	default:
		b.logger.Error("a listener stopped serving, and the broker with it", "listener", l.cfg.Name, "err", err)
		b.reportServeErr(fmt.Errorf("riverstream: listener %q: %w", l.cfg.Name, err))
	}
}

// serveAdmin serves the operations endpoint until it is stopped.
func (b *Broker) serveAdmin() {
	defer b.serving.Done()
	if err := b.http.Serve(b.admin); err != nil && !errors.Is(err, http.ErrServerClosed) {
		b.logger.Error("the operations endpoint stopped serving, and the broker with it", "err", err)
		b.reportServeErr(fmt.Errorf("riverstream: the operations endpoint: %w", err))
	}
}

// stopServing has the servers stop, and lets go of what they were serving.
// It is safe to call more than once.
func (b *Broker) stopServing() {
	b.stop()
	b.mu.Lock()
	defer b.mu.Unlock()
	// A server not running cannot let its listener go itself.
	for _, l := range b.listeners {
		_ = l.net.Close()
	}
	if b.http != nil {
		_ = b.http.Close()
	} else if b.admin != nil {
		_ = b.admin.Close()
	}
}

// Close stops the broker if it is serving, waits for the connections to be
// let go, and releases the storage. It is safe to call more than once, and
// returns what the storage did the first time.
func (b *Broker) Close() error {
	b.closeOnce.Do(func() {
		b.stopServing()
		b.serving.Wait()
		// The coordinator's timers and held requests go before the
		// storage they would write to.
		b.engine.Close()
		b.closeErr = b.store.Close()
	})
	return b.closeErr
}
