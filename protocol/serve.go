package protocol

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"
)

// ServeConfig bounds how Serve serves a listener.
type ServeConfig struct {
	// MaxConnections is how many connections may be open at once. One over
	// it is closed as it comes in, as Kafka closes its own over
	// max.connections. Zero is no limit.
	MaxConnections int
	// DrainFor is how long a shutdown gives the connections to answer the
	// requests they have in hand. A connection with nothing in hand is let
	// go at once. One still with a request in hand after the time has
	// passed has its connection closed, which ends the waiting. The default
	// is 5 seconds.
	DrainFor time.Duration
	// Prepare is called for every admitted connection before the server
	// speaks its protocol on it, in the connection's own goroutine. It may
	// wrap the connection, as TLS does, and must not block other
	// connections. A failure closes the connection and serves nothing on
	// it. The context ends when the broker shuts down.
	Prepare func(ctx context.Context, conn net.Conn) (net.Conn, error)
	// Cut is called once, after DrainFor has passed and before the
	// connections are closed. It is the shutdown's last chance to end work
	// a server holds that does not touch its connection, such as a long
	// fetch waiting on a store. It must be safe to call on a broker that
	// already stopped.
	Cut func()
	// OnPanic is told of a panic in a connection's serving, which would
	// otherwise end the process. The connection is closed and the broker
	// goes on. With none, the panic is recovered and nothing is told.
	OnPanic func(recovered any)
}

// defaultDrainFor is how long a shutdown waits for the requests in hand
// when the config names no time.
const defaultDrainFor = 5 * time.Second

// withDefaults returns the config with its zero fields set to their defaults.
func (c ServeConfig) withDefaults() ServeConfig {
	if c.DrainFor == 0 {
		c.DrainFor = defaultDrainFor
	}
	return c
}

// Serve serves connections on a listener for as long as the context lives.
// Every connection is handed to the server on a goroutine of its own, so
// that one connection waiting on a long request holds no other back.
//
// When the context ends, Serve stops accepting and drains: a connection with
// nothing in hand is let go at once, by having its read end, and one with a
// request in hand is given DrainFor to answer it, after which its
// connection is closed. Serve returns once the server is done with every
// connection. It owns the listener, and closes it.
//
// Serve returns nil when the context ended, and an error it could not serve
// on otherwise, such as a listener closed under it.
func Serve(ctx context.Context, l net.Listener, s Server, cfg ServeConfig) error {
	cfg = cfg.withDefaults()
	conns := newConnections(cfg.MaxConnections)
	var serving sync.WaitGroup
	// served is closed once every connection that was taken has been let
	// go. returned is closed when Serve returns, which is the shutdown's
	// cue to give up when the listener was closed under Serve instead.
	served, returned, shutdown := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var cutOnce sync.Once
	cut := func() {
		if cfg.Cut != nil {
			cutOnce.Do(cfg.Cut)
		}
	}
	defer close(returned)
	go func() {
		defer close(shutdown)
		select {
		case <-ctx.Done():
		case <-returned:
			return
		}
		// Nothing more is served. A connection with nothing in hand
		// has its read end here; one with a request in hand reads
		// nothing until it is done, and then returns.
		conns.poke()
		_ = l.Close()
		select {
		case <-served:
		case <-time.After(cfg.DrainFor):
			// What is still in hand is cut short: first the work that
			// does not touch its connection, then the connection.
			cut()
			conns.closeAll()
			<-served
		}
	}()

	for {
		conn, err := accept(ctx, l)
		if err != nil {
			// The listener is closed, and no more will come: what
			// was taken is let go as it is done with.
			go func() {
				serving.Wait()
				close(served)
			}()
			if ctx.Err() != nil {
				// The shutdown closed it.
				<-shutdown
				return nil
			}
			// It was closed under Serve.
			cut()
			conns.poke()
			conns.closeAll()
			<-served
			return err
		}
		if !conns.admit(conn) {
			// Over the limit, or shutting down: closed at once.
			continue
		}
		serving.Add(1)
		go func(raw net.Conn) {
			defer serving.Done()
			defer conns.release(raw)
			defer func() {
				if recovered := recover(); recovered != nil {
					if cfg.OnPanic != nil {
						cfg.OnPanic(recovered)
					}
					_ = raw.Close()
				}
			}()
			served := raw
			if cfg.Prepare != nil {
				prepared, err := cfg.Prepare(ctx, raw)
				if err != nil {
					_ = raw.Close()
					return
				}
				if prepared == nil {
					_ = raw.Close()
					return
				}
				served = prepared
			}
			s.Handle(ctx, served)
		}(conn)
	}
}

// accept takes a connection, retrying a failure that may pass. A listener
// that is closed ends the loop at once; a resource failure such as a
// momentary shortage of file descriptors is given a few chances rather than
// taking the broker down with it.
func accept(ctx context.Context, l net.Listener) (net.Conn, error) {
	delay := 5 * time.Millisecond
	for attempt := 0; ; attempt++ {
		conn, err := l.Accept()
		if err == nil {
			return conn, nil
		}
		if errors.Is(err, net.ErrClosed) || ctx.Err() != nil || attempt == 4 {
			return nil, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, err
		}
		delay = min(delay*2, time.Second)
	}
}

// connections are the connections being served.
type connections struct {
	mu sync.Mutex
	// limit is how many connections may be open at once. Zero is no limit.
	limit int
	// closed says Serve has stopped serving, and takes no more.
	closed bool
	live   map[net.Conn]struct{}
}

func newConnections(limit int) *connections {
	return &connections{limit: limit, live: map[net.Conn]struct{}{}}
}

// admit takes a connection to serve, and says whether it was taken. One over
// the limit, or one that came once serving stopped, is closed and refused.
func (c *connections) admit(conn net.Conn) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || (c.limit > 0 && len(c.live) >= c.limit) {
		_ = conn.Close()
		return false
	}
	c.live[conn] = struct{}{}
	return true
}

// release gives up a connection the server is done with.
func (c *connections) release(conn net.Conn) {
	c.mu.Lock()
	delete(c.live, conn)
	c.mu.Unlock()
}

// poke stops Serve from serving more, and ends the read of every connection
// being served: one with nothing in hand finds its read over, and one with a
// request in hand finds it over when it next reads, which is after it has
// answered.
func (c *connections) poke() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	for conn := range c.live {
		_ = conn.SetReadDeadline(aWhileAgo)
	}
}

// closeAll closes every connection being served, which ends whatever is
// being done on them.
func (c *connections) closeAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for conn := range c.live {
		_ = conn.Close()
	}
}

// aWhileAgo is a deadline that has passed, so that a read under it ends at
// once.
var aWhileAgo = time.Unix(1, 0)
