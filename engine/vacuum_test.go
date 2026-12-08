package engine

import (
	"context"
	stderrors "errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
)

// vacuumStore is an in-memory backend that answers a vacuum from its own
// book: the room it says is reclaimable is the room a vacuum says it gave
// back, and it counts its vacuums.
type vacuumStore struct {
	store.Store

	mu          sync.Mutex
	reclaimable int64
	vacuums     int
}

func (v *vacuumStore) ReclaimableBytes(context.Context) (int64, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.reclaimable, nil
}

func (v *vacuumStore) Vacuum(_ context.Context, minReclaim int64) (int64, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.vacuums++
	if v.reclaimable <= minReclaim {
		return 0, nil
	}
	reclaimed := v.reclaimable
	v.reclaimable = 0
	return reclaimed, nil
}

// count is how many vacuums have run.
func (v *vacuumStore) count() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.vacuums
}

// newVacuumEngine returns an engine over a backend that vacuums from its own
// book. A zero field of the config takes its default.
func newVacuumEngine(t *testing.T, cfg Config, reclaimable int64) (*Engine, *vacuumStore) {
	t.Helper()
	s := &vacuumStore{Store: mem.New(), reclaimable: reclaimable}
	e, err := New(cfg, s)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return e, s
}

// traffic sends a produce through the engine, to a stream there need be
// none of: a produce in flight is traffic all the same, which is all the
// idle vacuum waits out.
func traffic(ctx context.Context, e *Engine) {
	e.Produce(ctx, ProduceRequest{Streams: []ProduceStream{{Name: "orders", Partitions: []ProducePartition{{Partition: 0, Batches: nil}}}}})
}

func TestRunVacuum(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		e, s := newVacuumEngine(t, Config{VacuumInterval: time.Hour, VacuumIdle: time.Minute, VacuumMinReclaim: 64 << 20}, 128<<20)

		done := make(chan error, 1)
		go func() { done <- e.RunVacuum(ctx) }()
		// The first look runs at once, on a broker that has never taken a
		// produce: the room is given back at start.
		synctest.Wait()
		if s.count() != 1 {
			t.Fatalf("%d vacuums ran at start, want one", s.count())
		}
		stats := e.Maintenance().Vacuum
		if stats.Runs != 1 || stats.Failures != 0 || stats.LastReclaimedBytes != 128<<20 || stats.ReclaimableBytes != 0 {
			t.Errorf("the vacuum stats are %+v after one vacuum", stats)
		}
		if stats.LastRun.IsZero() {
			t.Error("the vacuum stats say no vacuum has run")
		}

		// An hour later there is nothing left worth a rewrite: no second
		// vacuum.
		time.Sleep(time.Hour)
		synctest.Wait()
		if s.count() != 1 {
			t.Errorf("%d vacuums ran, want the one from start", s.count())
		}
		cancel()
		if err := <-done; err != nil {
			t.Errorf("RunVacuum returned %v, want nil when the context ends", err)
		}
	})
}

// TestVacuumWaitsOutTraffic has the loop hold off while produces keep coming,
// and vacuum once they have been gone long enough.
func TestVacuumWaitsOutTraffic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		e, s := newVacuumEngine(t, Config{VacuumInterval: time.Minute, VacuumIdle: time.Minute, VacuumMinReclaim: 64 << 20}, 128<<20)

		// Traffic first, so that the look at start finds the broker busy.
		traffic(ctx, e)
		done := make(chan error, 1)
		go func() { done <- e.RunVacuum(ctx) }()
		synctest.Wait()
		// Half a minute later, traffic again: a minute after that, the
		// produce is only half a minute old, and the vacuum waits on.
		time.Sleep(30 * time.Second)
		traffic(ctx, e)
		time.Sleep(time.Minute)
		synctest.Wait()
		if s.count() != 0 {
			t.Fatalf("%d vacuums ran under traffic, want none", s.count())
		}
		// A minute more without a produce, and the room is given back.
		time.Sleep(time.Minute)
		synctest.Wait()
		if s.count() != 1 {
			t.Errorf("%d vacuums ran once the traffic was gone, want one", s.count())
		}
	})
}

// TestVacuumOfTooLittleRoom has the loop leave a storage alone whose
// reclaimable room is not worth a rewrite, and say what it holds.
func TestVacuumOfTooLittleRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		e, s := newVacuumEngine(t, Config{VacuumInterval: time.Minute, VacuumIdle: time.Minute, VacuumMinReclaim: 64 << 20}, 64<<20)

		done := make(chan error, 1)
		go func() { done <- e.RunVacuum(ctx) }()
		synctest.Wait()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if s.count() != 0 {
			t.Errorf("%d vacuums ran over too little room, want none", s.count())
		}
		if room := e.Maintenance().Vacuum.ReclaimableBytes; room != 64<<20 {
			t.Errorf("the stats say %d bytes are reclaimable, want the %d the storage holds", room, 64<<20)
		}
	})
}

// TestVacuumTurnedOff has a negative VacuumIdle keep the loop from ever
// finding the broker idle, however much room there is.
func TestVacuumTurnedOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		e, s := newVacuumEngine(t, Config{VacuumInterval: time.Minute, VacuumIdle: -1, VacuumMinReclaim: 64 << 20}, 128<<20)

		done := make(chan error, 1)
		go func() { done <- e.RunVacuum(ctx) }()
		synctest.Wait()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if s.count() != 0 {
			t.Errorf("%d vacuums ran, want none from a broker never idle enough", s.count())
		}
	})
}

// TestVacuumCalledFor has the called-for vacuum run however busy the broker
// is and however little the room, and one that cannot be run fail as
// unsupported.
func TestVacuumCalledFor(t *testing.T) {
	ctx := context.Background()
	e, _ := newVacuumEngine(t, Config{}, 1)

	// The room is far below the worthwhile, and traffic is as fresh as it
	// gets: neither is the called-for vacuum's to wait out.
	traffic(ctx, e)
	reclaimed, err := e.Vacuum(ctx)
	if err != nil {
		t.Fatalf("Vacuum: %v", err)
	}
	if reclaimed != 1 {
		t.Errorf("Vacuum gave back %d bytes, want the one the storage held", reclaimed)
	}
	stats := e.Maintenance().Vacuum
	if stats.Runs != 1 || stats.LastReclaimedBytes != 1 {
		t.Errorf("the vacuum stats are %+v after one called-for vacuum", stats)
	}

	plain, _ := newEngine(t, Config{})
	if _, err := plain.Vacuum(ctx); !stderrors.Is(err, errors.Unsupported) {
		t.Errorf("Vacuum of a storage that cannot be = %v, want an Unsupported error", err)
	}
	if stats := plain.Maintenance().Vacuum; stats.ReclaimableBytes != -1 {
		t.Errorf("the vacuum stats say %d bytes are reclaimable, want -1 for a storage that cannot be", stats.ReclaimableBytes)
	}
	if err := plain.RunVacuum(ctx); err != nil {
		t.Errorf("RunVacuum over a storage that cannot be returned %v, want nil", err)
	}
}
