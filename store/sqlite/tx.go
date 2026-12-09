package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"
)

// errAbort ends a write transaction early without failing. The transaction is
// committed, with whatever it did before, and the caller gets no error. An
// append that turns out to be a duplicate is what uses it.
var errAbort = stderrors.New("sqlite: abort the transaction")

// write runs fn in a write transaction and returns what fn returns. The
// transaction is committed when fn returns nil or errAbort, and rolled back
// when it returns any other error.
//
// Only one write transaction runs at a time. The mutex lets writers from this
// process queue up, and the transaction takes the database's write lock as it
// begins, before its first statement, so that it never fails halfway through
// for a lock it could have taken at the start.
func write[T any](ctx context.Context, d *database, fn func(tx *sql.Tx) (T, error)) (T, error) {
	var zero T
	if err := d.closedErr(); err != nil {
		return zero, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.closedErr(); err != nil {
		return zero, err
	}
	tx, err := d.writes.BeginTx(ctx, nil)
	if err != nil {
		return zero, wrap(err)
	}
	result, err := fn(tx)
	if err != nil && !stderrors.Is(err, errAbort) {
		_ = tx.Rollback()
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		_ = tx.Rollback()
		return zero, wrap(err)
	}
	d.written.Store(true)
	if d.changed != nil {
		d.changed()
	}
	return result, nil
}

// update runs fn, which returns nothing, in a write transaction.
func update(ctx context.Context, d *database, fn func(tx *sql.Tx) error) error {
	_, err := write(ctx, d, func(tx *sql.Tx) (struct{}, error) { return struct{}{}, fn(tx) })
	return err
}

// read runs fn in a read transaction and returns what fn returns. The
// transaction sees the database as it was when it began, and takes no lock
// that a writer needs.
func read[T any](ctx context.Context, d *database, fn func(tx *sql.Tx) (T, error)) (T, error) {
	var zero T
	if err := d.closedErr(); err != nil {
		return zero, err
	}
	if d.memory {
		// A memory database has the one connection, which the writer
		// is about to use or has just used. The mutex hands it over
		// rather than letting readers take it from a waiting writer.
		d.mu.Lock()
		defer d.mu.Unlock()
	}
	tx, err := d.reads.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return zero, wrap(err)
	}
	result, err := fn(tx)
	if err != nil {
		_ = tx.Rollback()
		return zero, err
	}
	if err := tx.Commit(); err != nil {
		_ = tx.Rollback()
		return zero, wrap(err)
	}
	return result, nil
}

// query runs fn, which returns nothing, in a read transaction.
func query(ctx context.Context, d *database, fn func(tx *sql.Tx) error) error {
	_, err := read(ctx, d, func(tx *sql.Tx) (struct{}, error) { return struct{}{}, fn(tx) })
	return err
}

// run executes a statement, and gives a failure its code.
func run(ctx context.Context, tx *sql.Tx, query string, args ...any) error {
	_, err := tx.ExecContext(ctx, query, args...)
	return wrap(err)
}

// exec executes a statement that must change a row, and returns want when it
// changes none.
func exec(ctx context.Context, tx *sql.Tx, want error, query string, args ...any) error {
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return wrap(err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return wrap(err)
	}
	if n == 0 {
		return want
	}
	return nil
}

// closeRows closes rows when the caller returns. A failure that happened
// while reading them is reported by rows.Err, which every caller checks, so
// the one from closing is not worth a check of its own.
func closeRows(rows *sql.Rows) {
	_ = rows.Close()
}
