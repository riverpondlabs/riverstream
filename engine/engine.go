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
	"github.com/riverpondlabs/riverstream/record"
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
	// fetches is where reads still have records to give in each partition,
	// which retention and compaction leave where they are.
	fetches fetchHolds
	// logLocks orders a read's planning of a partition against a rewrite of
	// its log, so that a hold registered while a rewrite is underway is
	// either seen by it or waits for it.
	logLocks logLocks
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

	// vacuumer is the backend's vacuum, when it has one: the engine runs
	// it in the broker's idle moments and on the operations endpoint's
	// say-so, and vacuumMu keeps two of it from running at once.
	// lastAppend is when a produce last came in, which is when the broker
	// last stopped being idle, and the rest count the vacuums for the
	// operations endpoint.
	vacuumer          store.VacuumStore
	vacuumMu          sync.Mutex
	lastAppend        atomic.Int64
	vacuumRuns        atomic.Uint64
	vacuumFailures    atomic.Uint64
	vacuumLast        atomic.Int64
	vacuumReclaimed   atomic.Int64
	vacuumReclaimable atomic.Int64
}

// MaintenanceStats is what the maintenance loop has done.
type MaintenanceStats struct {
	// Runs is how many passes have run, and Failures how many ended with an
	// error.
	Runs     uint64 `json:"runs"`
	Failures uint64 `json:"failures"`
	// LastRun is when the latest pass started, or the zero time before one.
	LastRun time.Time `json:"last_run"`
	// Vacuum is what the storage's vacuums have done.
	Vacuum VacuumStats `json:"vacuum"`
}

// VacuumStats is what the storage's vacuums have done, and what room there
// is for one to do again.
type VacuumStats struct {
	// Runs is how many vacuums have run, and Failures how many ended with
	// an error.
	Runs     uint64 `json:"runs"`
	Failures uint64 `json:"failures"`
	// LastRun is when the latest vacuum started, or the zero time before
	// one.
	LastRun time.Time `json:"last_run"`
	// LastReclaimedBytes is how much room the latest vacuum gave back.
	LastReclaimedBytes int64 `json:"last_reclaimed_bytes"`
	// ReclaimableBytes is the room a vacuum would give back, as of the
	// vacuum loop's last look, and -1 when the storage cannot be vacuumed.
	// It is nothing before the loop's first look.
	ReclaimableBytes int64 `json:"reclaimable_bytes"`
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
		Vacuum:   e.vacuumStats(),
	}
}

// vacuumStats is what the storage's vacuums have done.
func (e *Engine) vacuumStats() VacuumStats {
	reclaimable := e.vacuumReclaimable.Load()
	if e.vacuumer == nil {
		reclaimable = -1
	}
	last := e.vacuumLast.Load()
	var at time.Time
	if last != 0 {
		at = time.Unix(0, last).UTC()
	}
	return VacuumStats{
		Runs:               e.vacuumRuns.Load(),
		Failures:           e.vacuumFailures.Load(),
		LastRun:            at,
		LastReclaimedBytes: e.vacuumReclaimed.Load(),
		ReclaimableBytes:   reclaimable,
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
	vacuumer, _ := store.AsVacuumStore(s)
	return &Engine{cfg: cfg, log: cfg.Logger, store: s, cache: newStreamCache(), notify: newNotifier(), groups: groups, vacuumer: vacuumer, done: make(chan struct{})}, nil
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

// Retention is how long records are kept on a stream that does not set its
// own retention. A negative one keeps them for good.
func (e *Engine) Retention() time.Duration { return e.cfg.Retention }

// TimestampType is who timestamps records on a stream that does not say of
// its own.
func (e *Engine) TimestampType() record.TimestampType { return e.cfg.TimestampType }

// MaxTimestampSkew is how far ahead of the engine's clock a record's
// timestamp may be on a stream that does not set its own limit. A negative
// one is no limit.
func (e *Engine) MaxTimestampSkew() time.Duration { return e.cfg.MaxTimestampSkew }

// MaxTimestampLag is how far behind the engine's clock a record's timestamp
// may be on a stream that does not set its own limit. A negative one is no
// limit.
func (e *Engine) MaxTimestampLag() time.Duration { return e.cfg.MaxTimestampLag }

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

// OpenLogFiles is how many stream log files the backend holds open, and
// whether it can say: a backend that keeps its logs in memory holds none.
func (e *Engine) OpenLogFiles() (int, bool) {
	if l, ok := store.AsLogFileStore(e.store); ok {
		return l.OpenLogFiles(), true
	}
	return 0, false
}

// FetchHolds is how many reads are keeping a partition's records where they
// are, having them still to give. It is for the operations endpoint.
func (e *Engine) FetchHolds() int {
	return e.fetches.count()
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
