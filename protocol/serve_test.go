package protocol_test

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/protocol"
)

// echo is a Server for the tests. It answers every frame with the same
// frame after holding it for a while, counts what it took in hand to answer,
// and tells, on held, when it takes a frame in hand.
type echo struct {
	hold   time.Duration
	served atomic.Int32
	held   chan struct{}
}

func (e *echo) Name() string { return "echo" }

func (e *echo) Handle(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	buf := make([]byte, 0, protocol.Chunk)
	for {
		if ctx.Err() != nil {
			// The broker is shutting down: what was in hand has been
			// answered, and nothing more is read.
			return
		}
		frame, err := protocol.ReadFrame(conn, buf, limits)
		if err != nil {
			return
		}
		buf = frame
		select {
		case e.held <- struct{}{}:
		default:
		}
		// A request in hand is answered whatever becomes of the context:
		// that is what Handle promises. It is counted before it is
		// answered, so that a client holding its answer never finds the
		// count one behind it.
		time.Sleep(e.hold)
		e.served.Add(1)
		if err := protocol.Framed(frame).Write(conn, limits); err != nil {
			return
		}
	}
}

// take waits until the server has taken a frame in hand, so that a test
// does not sleep and hope it has.
func (e *echo) take(t *testing.T) {
	t.Helper()
	select {
	case <-e.held:
	case <-time.After(5 * time.Second):
		t.Fatal("the server took nothing in hand")
	}
}

// serving is an echo server on a local listener, with what a test needs to
// stop it and see it stop.
type serving struct {
	echo *echo
	addr string
	stop context.CancelFunc
	done <-chan error
}

// start serves an echo server with the config. It is stopped with the test.
func start(t *testing.T, hold time.Duration, cfg protocol.ServeConfig) *serving {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	e := &echo{hold: hold, held: make(chan struct{}, 16)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- protocol.Serve(ctx, l, e, cfg) }()
	t.Cleanup(cancel)
	return &serving{echo: e, addr: l.Addr().String(), stop: cancel, done: done}
}

// stopped waits for Serve to return, within a generous bound.
func (s *serving) stopped(t *testing.T) error {
	t.Helper()
	select {
	case err := <-s.done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return")
		return nil
	}
}

// dial connects to the address, closed with the test.
func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// limits are what the tests read and write frames under: a size a test never
// exceeds, and a timeout that keeps a connection never answered from
// hanging one.
var limits = protocol.FrameLimits{MaxBytes: 1 << 20, Timeout: 5 * time.Second}

// send writes a frame.
func send(t *testing.T, c net.Conn, body []byte) {
	t.Helper()
	if err := protocol.Framed(body).Write(c, limits); err != nil {
		t.Fatalf("write %q: %v", body, err)
	}
}

// receive reads a frame.
func receive(c net.Conn) ([]byte, error) {
	return protocol.ReadFrame(c, nil, limits)
}

// ask writes a frame and returns the echo of it.
func ask(t *testing.T, c net.Conn, body []byte) ([]byte, error) {
	t.Helper()
	if err := protocol.Framed(body).Write(c, limits); err != nil {
		return nil, err
	}
	return receive(c)
}

// Each connection is served on its own: one waiting on a long request holds
// no other back.
func TestServeAnswersConnectionsAtOnce(t *testing.T) {
	s := start(t, 200*time.Millisecond, protocol.ServeConfig{})
	var wg sync.WaitGroup
	started := time.Now()
	for i := range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, err := net.Dial("tcp", s.addr)
			if err != nil {
				return
			}
			defer c.Close()
			if echoed, err := ask(t, c, []byte{byte(i)}); err != nil || len(echoed) != 1 || echoed[0] != byte(i) {
				t.Errorf("connection %d: %q, %v", i, echoed, err)
			}
		}()
	}
	wg.Wait()
	// One after another would have taken a second; at once takes the hold.
	if elapsed := time.Since(started); elapsed > 600*time.Millisecond {
		t.Errorf("five held requests took %s", elapsed)
	}
	if s.echo.served.Load() != 5 {
		t.Errorf("%d requests were answered, want 5", s.echo.served.Load())
	}
	s.stop()
	if err := s.stopped(t); err != nil {
		t.Errorf("Serve returned %v, want nil", err)
	}
}

// A connection over the limit is closed as it comes in, and one is let in
// again once the server is done with the first.
func TestServeLimitsConnections(t *testing.T) {
	s := start(t, 0, protocol.ServeConfig{MaxConnections: 1})
	first := dial(t, s.addr)
	if _, err := ask(t, first, []byte("one")); err != nil {
		t.Fatalf("the first connection: %v", err)
	}
	if _, err := ask(t, dial(t, s.addr), []byte("two")); err == nil {
		t.Error("a second connection was answered over the limit")
	}
	_ = first.Close()
	// The server lets go of the first once it reads that it is gone,
	// which may be a moment after the close.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if echoed, err := ask(t, dial(t, s.addr), []byte("two")); err == nil && string(echoed) == "two" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no connection was let in again once the first was closed")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A shutdown lets go at once of a connection with nothing in hand, and
// answers the request a connection has in hand.
func TestShutdownDrains(t *testing.T) {
	s := start(t, 300*time.Millisecond, protocol.ServeConfig{DrainFor: time.Second})
	idle := dial(t, s.addr)
	if _, err := ask(t, idle, []byte("warm")); err != nil {
		t.Fatalf("warming the idle connection: %v", err)
	}
	s.echo.take(t)
	// A request is put in hand on another, which the server holds.
	inHand := dial(t, s.addr)
	send(t, inHand, []byte("answer me"))
	s.echo.take(t)

	started := time.Now()
	s.stop()
	// The idle one is let go at once: its read ends with the connection.
	if echoed, err := receive(idle); err == nil {
		t.Errorf("the idle connection was answered %q", echoed)
	}
	// The request in hand is answered all the same, with the context gone.
	if echoed, err := receive(inHand); err != nil || string(echoed) != "answer me" {
		t.Errorf("the request in hand: %q, %v", echoed, err)
	}
	if err := s.stopped(t); err != nil {
		t.Errorf("Serve returned %v, want nil", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("the shutdown took %s", elapsed)
	}
}

// A request still in hand once the time to drain has passed is cut short:
// its connection is closed, and Serve does not wait for it past that.
func TestShutdownCutsWhatIsStillInHand(t *testing.T) {
	s := start(t, 600*time.Millisecond, protocol.ServeConfig{DrainFor: 50 * time.Millisecond})
	c := dial(t, s.addr)
	send(t, c, []byte("a long one"))
	s.echo.take(t)
	s.stop()
	if echoed, err := receive(c); err == nil {
		t.Errorf("the request in hand was answered %q after the time to drain", echoed)
	}
	if err := s.stopped(t); err != nil {
		t.Errorf("Serve returned %v, want nil", err)
	}
}

// A listener closed under Serve ends it with the error and lets go of what
// it was serving.
func TestServeEndsWithItsListener(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	e := &echo{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- protocol.Serve(ctx, l, e, protocol.ServeConfig{}) }()

	c := dial(t, l.Addr().String())
	if _, err := ask(t, c, []byte("one")); err != nil {
		t.Fatalf("before the listener was closed: %v", err)
	}
	_ = l.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Error("Serve returned nil for a listener closed under it")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return once its listener was closed")
	}
	if echoed, err := ask(t, c, []byte("two")); err == nil {
		t.Errorf("a connection was answered %q after the listener was closed", echoed)
	}
}

// A connection being prepared, as TLS does its handshake, holds up no other
// connection: the listener has accepted it and moved on.
func TestPrepareDoesNotHoldTheListener(t *testing.T) {
	var first atomic.Bool
	preparing := make(chan struct{})
	release := make(chan struct{})
	s := start(t, 0, protocol.ServeConfig{Prepare: func(ctx context.Context, conn net.Conn) (net.Conn, error) {
		if first.CompareAndSwap(false, true) {
			close(preparing)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return conn, nil
	}})
	_ = dial(t, s.addr)
	select {
	case <-preparing:
	case <-time.After(5 * time.Second):
		t.Fatal("the first connection was not prepared")
	}
	other := dial(t, s.addr)
	if echoed, err := ask(t, other, []byte("second")); err != nil || string(echoed) != "second" {
		t.Errorf("a second connection while the first is prepared: %q, %v", echoed, err)
	}
	close(release)
}

// panicking is a Server that panics on its first connection and serves the
// rest, so that a test can see one connection's fault not end the broker.
type panicking struct {
	once  atomic.Bool
	after func()
}

func (p *panicking) Name() string { return "panicking" }

func (p *panicking) Handle(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	if p.once.CompareAndSwap(false, true) {
		panic("a connection's fault")
	}
	if p.after != nil {
		p.after()
	}
}

func TestPanicInAConnectionDoesNotEndTheBroker(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := &panicking{}
	served := make(chan struct{})
	p.after = func() { close(served) }
	done := make(chan error, 1)
	go func() { done <- protocol.Serve(ctx, l, p, protocol.ServeConfig{}) }()

	_ = dial(t, l.Addr().String())
	second := dial(t, l.Addr().String())
	select {
	case <-served:
	case <-time.After(5 * time.Second):
		t.Fatal("the broker did not serve a connection after one panicked")
	}
	_ = second.Close()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Serve returned %v after a connection panicked", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return")
	}
}
