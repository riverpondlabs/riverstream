package engine

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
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
	// compacted is where compaction last left each partition it has
	// compacted, which says when the partition is to be compacted again.
	compacted compactionMarks
	// locks serializes reading and changing one stream's configuration, so
	// that a read does not cache a value an alter is replacing, without
	// holding up every other stream. A stream is locked while it is asked
	// for, and no longer.
	locks streamLocks
	// groups runs the consumer groups.
	groups *coordinator.Coordinator
	// done is closed by Close, which ends waits that are not tied to a
	// request's context, such as a fetch waiting for records.
	done      chan struct{}
	closeOnce sync.Once

	// maintenance counts the passes the maintenance loop has run, for the
	// operations endpoint.
	maintenanceRuns     atomic.Uint64
	maintenanceFailures atomic.Uint64
	maintenanceLast     atomic.Int64
}

// MaintenanceStats is what the maintenance loop has done.
type MaintenanceStats struct {
	// Runs is how many passes have run, and Failures how many ended with an
	// error.
	Runs     uint64 `json:"runs"`
	Failures uint64 `json:"failures"`
	// LastRun is when the latest pass started, or the zero time before one.
	LastRun time.Time `json:"last_run"`
}

// Maintenance returns what the maintenance loop has done.
func (e *Engine) Maintenance() MaintenanceStats {
	last := e.maintenanceLast.Load()
	var at time.Time
	if last != 0 {
		at = time.Unix(0, last).UTC()
	}
	return MaintenanceStats{
		Runs:     e.maintenanceRuns.Load(),
		Failures: e.maintenanceFailures.Load(),
		LastRun:  at,
	}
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
	return &Engine{cfg: cfg, log: cfg.Logger, store: s, cache: newStreamCache(), notify: newNotifier(), groups: groups, done: make(chan struct{})}, nil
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

// GroupCoordinator is the consumer group protocol a protocol adapter uses.
// It is an interface here, at the engine's edge, so that an adapter depends
// on what it calls rather than on the coordinator's concrete type.
type GroupCoordinator interface {
	Join(context.Context, coordinator.JoinRequest) coordinator.JoinResult
	Sync(context.Context, coordinator.SyncRequest) coordinator.SyncResult
	Heartbeat(context.Context, coordinator.HeartbeatRequest) error
	Leave(context.Context, coordinator.LeaveRequest) []coordinator.LeaveResult
	Commit(context.Context, coordinator.CommitRequest) []coordinator.CommitResult
	FetchOffsets(context.Context, string, []domain.PartitionRef) (map[domain.PartitionRef]store.CommittedOffset, error)
	Describe(context.Context, []string) []coordinator.GroupDescription
	List(context.Context, []string) ([]store.GroupSummary, error)
	Delete(context.Context, []string) []coordinator.DeleteResult
	Config() coordinator.Config
}

// GroupCoordinator returns the groups' coordinator as the interface a
// protocol adapter needs.
func (e *Engine) GroupCoordinator() GroupCoordinator {
	return e.groups
}

// DefaultPartitions is how many partitions a stream gets when it is created
// without a number.
func (e *Engine) DefaultPartitions() int32 { return e.cfg.DefaultPartitions }

// AutoCreateStreams says whether asking for a stream that does not exist
// creates it.
func (e *Engine) AutoCreateStreams() bool { return e.cfg.AutoCreateStreams }

// MaxMessageBytes is the largest batch a stream takes when the stream does
// not set its own limit.
func (e *Engine) MaxMessageBytes() int { return e.cfg.MaxMessageBytes }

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
// coordinator is holding, its timers, and the fetches waiting for records. It
// does not close the backend, which is the caller's that opened it. Close is
// safe to call more than once.
func (e *Engine) Close() {
	e.closeOnce.Do(func() {
		close(e.done)
		e.groups.Close()
	})
}
