package pebble

import (
	"bytes"
	"context"
	stderrors "errors"
	"io"

	"github.com/cockroachdb/pebble/v2"
)

// reader is what the store and a snapshot of it have in common.
type reader interface {
	Get(key []byte) ([]byte, io.Closer, error)
	NewIter(o *pebble.IterOptions) (*pebble.Iterator, error)
}

var (
	_ reader = (*pebble.DB)(nil)
	_ reader = (*pebble.Snapshot)(nil)
)

// writes is the batch of writes a method is made of. A write that fails is
// kept and reported when the method is done, so that each need not be
// checked on its own, and the writes after a failure are not made.
type writes struct {
	batch *pebble.Batch
	err   error
}

func (w *writes) set(key, value []byte) {
	if w.err == nil {
		w.err = w.batch.Set(key, value, nil)
	}
}

func (w *writes) delete(key []byte) {
	if w.err == nil {
		w.err = w.batch.Delete(key, nil)
	}
}

func (w *writes) deleteRange(start, end []byte) {
	if w.err == nil {
		w.err = w.batch.DeleteRange(start, end, nil)
	}
}

// read runs fn on a snapshot of the store and returns what fn returns.
// Everything fn reads is as of one moment: a writer may commit while it runs,
// and fn sees neither half of it. A read takes no lock that a writer needs.
func read[T any](ctx context.Context, b *Backend, fn func(snap *pebble.Snapshot) (T, error)) (T, error) {
	var zero T
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.ready(ctx); err != nil {
		return zero, err
	}
	snap := b.db.NewSnapshot()
	defer func() { _ = snap.Close() }()
	result, err := fn(snap)
	if err != nil {
		return zero, err
	}
	return result, ctx.Err()
}

// write runs fn in one batch of writes and returns what fn returns. The
// batch is committed when fn returns nil and every write in it was made, and
// dropped when fn returns any other error or the context has ended.
//
// Only one write runs at a time. What a writer reads before it commits is
// what it writes over, as no other writer commits in between, and the whole
// batch is applied at once or not at all.
func write[T any](ctx context.Context, b *Backend, fn func(tx *writes) (T, error)) (T, error) {
	var zero T
	b.mu.RLock()
	defer b.mu.RUnlock()
	b.writeMu.Lock()
	defer b.writeMu.Unlock()
	if err := b.ready(ctx); err != nil {
		return zero, err
	}
	tx := &writes{batch: b.db.NewBatch()}
	defer func() { _ = tx.batch.Close() }()
	result, err := fn(tx)
	if err == nil {
		err = tx.err
	}
	if err != nil {
		return zero, wrap(err)
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if err := tx.batch.Commit(b.writeOpts); err != nil {
		return zero, wrap(err)
	}
	return result, nil
}

// update runs fn, which returns nothing, in one batch of writes.
func update(ctx context.Context, b *Backend, fn func(tx *writes) error) error {
	_, err := write(ctx, b, func(tx *writes) (struct{}, error) { return struct{}{}, fn(tx) })
	return err
}

// get returns the value at key and whether it is there. The value is a copy
// of what the store holds: the one the store hands out is its own, and is
// gone once its closer is closed.
func get(r reader, key []byte) ([]byte, bool, error) {
	value, closer, err := r.Get(key)
	switch {
	case stderrors.Is(err, pebble.ErrNotFound):
		return nil, false, nil
	case err != nil:
		return nil, false, wrap(err)
	}
	out := bytes.Clone(value)
	_ = closer.Close()
	return out, true, nil
}

// closeIter closes an iterator when the caller returns. A failure that
// happened while reading it is reported by Error, which every caller checks,
// so the one from closing is not worth a check of its own.
func closeIter(iter *pebble.Iterator) {
	_ = iter.Close()
}
