package riverstream

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
)

// A listener that fails under Run is reported to the caller, rather than
// being logged and forgotten.
func TestRunReturnsAListenerError(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Listeners[0].Addr = "127.0.0.1:0"
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	b, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = b.Close() }()

	done := make(chan error, 1)
	go func() { done <- b.Run(context.Background()) }()
	// The listeners are bound before Run, so the one Serve takes is here.
	b.mu.Lock()
	listener := b.listeners[0]
	b.mu.Unlock()
	_ = listener.net.Close()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Run returned nil for a listener closed under it")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return for a listener closed under it")
	}
}

// A storage opener is the caller's, for a backend that is already open or is
// made another way.
func TestStorageOpener(t *testing.T) {
	backend := mem.New()
	cfg := DefaultConfig()
	cfg.Storage = Storage{Open: func(context.Context) (store.Store, error) { return backend, nil }}
	cfg.Listeners[0].Addr = "127.0.0.1:0"
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	b, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if b.Store() != backend {
		t.Error("the broker opened a storage of its own")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := backend.Ping(context.Background()); err == nil {
		t.Error("the backend was not closed with the broker")
	}
}

// A protocol registry makes a listener speak a protocol other than Kafka.
func TestProtocolRegistry(t *testing.T) {
	var called bool
	cfg := DefaultConfig()
	cfg.Listeners[0].Protocol, cfg.Listeners[0].Name, cfg.Listeners[0].Addr = "test", "test", "127.0.0.1:0"
	cfg.Protocols = map[string]ProtocolFactory{
		"test": func(deps ProtocolDeps) (protocol.Server, error) {
			called = true
			if deps.Listener.Name != "test" || deps.Engine == nil || deps.Store == nil {
				t.Errorf("the protocol was made with %+v", deps)
			}
			return testProtocol{}, nil
		},
	}
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	b, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = b.Close() }()
	if !called {
		t.Error("the protocol factory was not called")
	}
}

type testProtocol struct{}

func (testProtocol) Name() string { return "test" }

func (testProtocol) Handle(context.Context, net.Conn) {}
