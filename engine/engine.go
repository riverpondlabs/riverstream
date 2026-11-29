package engine

import (
	"errors"
	"log/slog"

	"github.com/riverpondlabs/riverstream/engine/coordinator"
	"github.com/riverpondlabs/riverstream/store"
)

// Engine implements the streaming semantics of the broker over a storage
// backend. It is safe for concurrent use.
//
// Every method reads what it needs from the backend and fails with the codes
// of package errors. A result that has an error for one partition, such as a
// produce to a partition that does not exist, reports it in that partition's
// place and is not an error of its own.
type Engine struct {
	cfg    Config
	log    *slog.Logger
	store  store.Store
	cache  streamCache
	notify notifier
	// groups runs the consumer groups.
	groups *coordinator.Coordinator
}

// New returns an engine over the backend. A zero field of the config takes
// its default, and a negative one is an error.
func New(cfg Config, s store.Store) (*Engine, error) {
	if s == nil {
		return nil, errors.New("engine: New needs a store")
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	groups, err := coordinator.New(cfg.Coordinator, s, s)
	if err != nil {
		return nil, err
	}
	return &Engine{cfg: cfg, log: cfg.Logger, store: s, cache: newStreamCache(), notify: newNotifier(), groups: groups}, nil
}

// Config returns the engine's configuration, with its defaults filled in.
func (e *Engine) Config() Config {
	return e.cfg
}

// Coordinator is the consumer group coordinator, which runs the groups of
// the engine.
func (e *Engine) Coordinator() *coordinator.Coordinator {
	return e.groups
}

// Principals returns the credentials users authenticate with, and whether the
// backend keeps any. A caller that manages users over a protocol goes through
// here rather than to the backend, so that the engine stays the one caller of
// a Store.
func (e *Engine) Principals() (store.PrincipalStore, bool) {
	return store.AsPrincipalStore(e.store)
}

// StorageLocation returns where the backend keeps its data, and whether it
// can say. A caller that answers a protocol's question after its log
// directories goes through here.
func (e *Engine) StorageLocation() (store.Location, bool) {
	if l, ok := store.AsLocationStore(e.store); ok {
		return l.Location(), true
	}
	return store.Location{}, false
}

// Close ends what the engine has in hand: the requests the consumer group
// coordinator is holding, and its timers. It does not close the backend,
// which is the caller's that opened it. Close is safe to call more than
// once.
func (e *Engine) Close() {
	e.groups.Close()
}
