package sqlite

import (
	"database/sql"
	stderrors "errors"
	"net/url"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"

	_ "modernc.org/sqlite" // registers the "sqlite" driver

	"github.com/riverpondlabs/riverstream/store"
)

// database is one SQLite database: a pool that reads, over as many
// connections as it was opened with, and one connection that writes, one
// transaction at a time. A memory database has the one connection for both,
// and the readers and the writer take turns on it.
type database struct {
	// reads serves read transactions.
	reads *sql.DB
	// writes serves write transactions, one at a time.
	writes *sql.DB
	// mu lets one writer at a time into the database from this process. A
	// memory database, whose readers share the writer's connection, takes
	// it for reads too.
	mu     sync.Mutex
	memory bool
	closed atomic.Bool
	// written says that a write transaction has committed on the database
	// since it was opened, so that its WAL holds something to fold into the
	// file before it is closed.
	written atomic.Bool
	// changed, when it is set, is told that a write transaction has
	// committed, before the writer is told that its write is done.
	changed func()
}

// openDatabase opens the database at path, a file or ":memory:", with the
// options. A file's connections keep a page cache of cacheKiB kibibytes; with
// none they keep SQLite's own.
func openDatabase(path string, opt options, cacheKiB int) (*database, error) {
	isMemory := path == memory
	if isMemory {
		// A memory database belongs to one connection. A second one would
		// see an empty database of its own.
		opt.maxOpenConns = 1
	}
	dsn := databaseDSN(path, opt, cacheKiB)
	writes, err := openPool(dsn, 1)
	if err != nil {
		return nil, err
	}
	d := &database{writes: writes, reads: writes, memory: isMemory}
	if !isMemory {
		// Readers get connections of their own, so that they never queue
		// behind a write, and a write never behind them.
		if d.reads, err = openPool(dsn, opt.maxOpenConns); err != nil {
			_ = writes.Close()
			return nil, err
		}
	}
	return d, nil
}

// openPool opens a pool of at most n connections to the database in dsn.
func openPool(dsn string, n int) (*sql.DB, error) {
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(n)
	db.SetMaxIdleConns(n)
	// A connection is kept for as long as it is healthy: there is no
	// server to reconnect to, and a fresh one would redo its pragmas.
	db.SetConnMaxLifetime(0)
	return db, nil
}

// databaseDSN is what the driver is given for the database at path.
func databaseDSN(path string, opt options, cacheKiB int) string {
	q := url.Values{}
	// A write transaction takes the database's write lock as it begins,
	// rather than when it first writes, which could fail a transaction
	// that had already read.
	q.Add("_txlock", "immediate")
	// The pragmas are set on every connection a pool opens.
	q.Add("_pragma", "busy_timeout("+strconv.FormatInt(opt.busyTimeout.Milliseconds(), 10)+")")
	q.Add("_pragma", "journal_mode(WAL)")
	q.Add("_pragma", "synchronous("+opt.synchronous+")")
	q.Add("_pragma", "foreign_keys(ON)")
	if cacheKiB > 0 {
		q.Add("_pragma", "cache_size(-"+strconv.Itoa(cacheKiB)+")")
	}
	if path == memory {
		return memory + "?" + q.Encode()
	}
	// A file: URI escapes the path, so that a directory with a space or a
	// question mark in its name is not cut short. An absolute path goes
	// behind an empty authority, which on Windows puts the drive letter
	// after a slash: file:///D:/data/stream.db. Without the slash the
	// drive would be read as the authority, as in file://D:/data.
	p := filepath.ToSlash(path)
	if isDrivePath(p) {
		p = "/" + p
	}
	u := url.URL{Scheme: "file", Path: p}
	u.RawQuery = q.Encode()
	return u.String()
}

// closedErr reports whether the database has been closed.
func (d *database) closedErr() error {
	if d.closed.Load() {
		return store.ErrClosed()
	}
	return nil
}

// close closes the database, and waits for the calls using it to be done. A
// file's WAL is folded into the file first, so that a copy of the file alone
// is complete, and so that a file can be removed after: Windows holds one
// that is open. A file that was not written to since it was opened has
// nothing to fold, and is only closed: the last connection to a file takes
// its WAL and its index away. A database that is still busy is left as it
// is: the WAL is read back at the next open.
func (d *database) close() error {
	if d.closed.Swap(true) {
		return nil
	}
	if !d.memory && d.written.Load() {
		_, _ = d.writes.Exec(`pragma wal_checkpoint(truncate)`)
	}
	err := d.writes.Close()
	if d.reads != d.writes {
		err = stderrors.Join(err, d.reads.Close())
	}
	return wrap(err)
}
