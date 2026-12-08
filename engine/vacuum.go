package engine

import (
	"context"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
)

// RunVacuum vacuums the storage in the broker's idle moments, every
// Config.VacuumInterval, until the context ends. It looks once first, so that
// room retention freed while the broker was down is given back at start. A
// storage that cannot be vacuumed is never looked at, and a broker whose
// VacuumIdle is negative never finds itself idle enough to be vacuumed. A
// look that fails is logged; the next looks all the same. RunVacuum returns
// nil when the context ends.
func (e *Engine) RunVacuum(ctx context.Context) error {
	if e.vacuumer == nil {
		return nil
	}
	e.vacuumIfIdle(ctx)
	ticker := time.NewTicker(e.cfg.VacuumInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			e.vacuumIfIdle(ctx)
		}
	}
}

// vacuumIfIdle vacuums the storage once the broker has gone long enough
// without an append, and the storage holds enough reclaimable room to be
// worth a rewrite. What the storage holds is remembered for the operations
// endpoint either way, as of this look.
func (e *Engine) vacuumIfIdle(ctx context.Context) {
	if e.cfg.VacuumIdle < 0 {
		return
	}
	if last := e.lastAppend.Load(); last != 0 && time.Since(time.Unix(0, last)) < e.cfg.VacuumIdle {
		return
	}
	reclaimable, err := e.vacuumer.ReclaimableBytes(ctx)
	if err != nil {
		if ctx.Err() == nil {
			e.log.Warn("the storage's reclaimable room cannot be read", "err", err)
		}
		return
	}
	e.vacuumReclaimable.Store(reclaimable)
	if reclaimable <= e.cfg.VacuumMinReclaim {
		return
	}
	if _, err := e.vacuum(ctx, e.cfg.VacuumMinReclaim); err != nil && ctx.Err() == nil {
		e.log.Warn("vacuum failed", "err", err)
	}
}

// Vacuum rewrites the storage so that it gives up the space deleted records
// left, and returns how many bytes that gave back. It waits for nothing: it
// is the operations endpoint's say-so, which a caller makes knowing the
// broker it is talking to, while the idle moment is RunVacuum's to wait for.
// A storage that cannot be vacuumed fails with errors.Unsupported.
func (e *Engine) Vacuum(ctx context.Context) (int64, error) {
	if e.vacuumer == nil {
		return 0, errors.New(errors.Unsupported, "the storage cannot be vacuumed")
	}
	return e.vacuum(ctx, 0)
}

// vacuum runs one vacuum and counts it. The mutex keeps the loop's vacuum
// and a called-for one from running at once: the storage would answer the
// second with the little the first had left.
func (e *Engine) vacuum(ctx context.Context, minReclaim int64) (int64, error) {
	e.vacuumMu.Lock()
	defer e.vacuumMu.Unlock()
	e.vacuumLast.Store(time.Now().UnixNano())
	reclaimed, err := e.vacuumer.Vacuum(ctx, minReclaim)
	e.vacuumRuns.Add(1)
	if err != nil {
		e.vacuumFailures.Add(1)
		return 0, err
	}
	e.vacuumReclaimed.Store(reclaimed)
	if left, err := e.vacuumer.ReclaimableBytes(ctx); err == nil {
		e.vacuumReclaimable.Store(left)
	}
	return reclaimed, nil
}
