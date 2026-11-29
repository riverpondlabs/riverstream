// Package sqlite is the storage backend that keeps a log in a SQLite
// database.
//
// The broker picks it with a URL:
//
//	sqlite:data/riverstream.db                    a file, relative to the working directory
//	sqlite:///var/lib/riverstream/riverstream.db  a file, by absolute path
//	sqlite:D:/data/riverstream.db                 a file, by absolute path on Windows
//	sqlite::memory:                               a database that lives only in this process
//
// The URL's query carries options. An option the backend does not know is an
// error, so that a typo is found at start rather than ignored:
//
//	busy_timeout    5s      how long a write waits for another process's lock
//	synchronous     normal  how surely a commit survives: off, normal or full
//	max_open_conns  8       how many connections serve reads at once
//
// The database runs in WAL mode, so that readers never wait for the writer.
// A file has a connection of its own for writes, so that a writer never
// waits behind the readers for one; there is one writer at a time, which
// takes the database's write lock as its transaction begins, before its first
// statement. A memory database lives in a single connection, which readers
// and the writer take turns on.
//
// The schema is created by migrations, each one a file in migrations/. A
// database written by a later version of riverstream, with migrations this
// one does not have, is refused rather than damaged.
package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" driver

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// Scheme is the URL scheme the backend serves.
const Scheme = "sqlite"

// Options and their defaults.
const (
	defaultBusyTimeout  = 5 * time.Second
	defaultMaxOpenConns = 8
)

var synchronousLevels = []string{"off", "normal", "full"}

// memory is the path of a database that lives only in this process.
const memory = ":memory:"

// Factory opens the backend, as store.Registry wants.
func Factory(ctx context.Context, opt store.Options) (store.Store, error) {
	options, path, err := parseOptions(opt.URL)
	if err != nil {
		return nil, err
	}
	return open(ctx, path, options)
}

// Open opens the database at path, a file or ":memory:", with the default
// options.
func Open(ctx context.Context, path string) (store.Store, error) {
	return open(ctx, path, defaultOptions())
}

// options are what a database is opened with.
type options struct {
	busyTimeout  time.Duration
	synchronous  string
	maxOpenConns int
}

func defaultOptions() options {
	return options{busyTimeout: defaultBusyTimeout, synchronous: "normal", maxOpenConns: defaultMaxOpenConns}
}

// parseOptions reads the path and the options from a URL.
func parseOptions(u *url.URL) (options, string, error) {
	opt := defaultOptions()
	path := u.Opaque
	if path == "" {
		if u.Host != "" {
			return opt, "", errors.New(errors.InvalidArgument, "the SQLite URL names the host %q; write the path after sqlite: without //, as in sqlite:data/riverstream.db", u.Host)
		}
		path = u.Path
		// In sqlite:///D:/data, the slash is part of the URL form and
		// not of the path.
		if isDrivePath(strings.TrimPrefix(path, "/")) {
			path = path[1:]
		}
	}
	if path == "" {
		return opt, "", errors.New(errors.InvalidArgument, "the SQLite URL names no database")
	}
	for key, values := range u.Query() {
		if len(values) != 1 {
			return opt, "", errors.New(errors.InvalidArgument, "SQLite option %q is given %d times", key, len(values))
		}
		var err error
		switch key {
		case "busy_timeout":
			opt.busyTimeout, err = time.ParseDuration(values[0])
			if err == nil && opt.busyTimeout <= 0 {
				err = errors.New(errors.InvalidArgument, "it is %s, and must be positive", values[0])
			}
		case "synchronous":
			opt.synchronous, err = parseChoice(values[0], synchronousLevels)
		case "max_open_conns":
			var n int
			n, err = strconv.Atoi(values[0])
			if err == nil && n < 1 {
				err = errors.New(errors.InvalidArgument, "it is %d, and must be at least 1", n)
			}
			opt.maxOpenConns = n
		default:
			err = errors.New(errors.InvalidArgument, "it is not an option; the options are busy_timeout, synchronous and max_open_conns")
		}
		if err != nil {
			return opt, "", errors.Wrapf(err, errors.InvalidArgument, "SQLite option %q", key)
		}
	}
	if path == memory {
		// A memory database belongs to one connection. A second
		// connection would see an empty database of its own.
		opt.maxOpenConns = 1
	}
	return opt, path, nil
}

// parseChoice returns value when it is one of the choices.
func parseChoice(value string, choices []string) (string, error) {
	for _, choice := range choices {
		if value == choice {
			return value, nil
		}
	}
	return "", errors.New(errors.InvalidArgument, "it is %q, and must be one of %s", value, strings.Join(choices, ", "))
}

// isDrivePath reports whether a path starts with a Windows drive letter and
// a colon, as in D:/data.
func isDrivePath(path string) bool {
	return len(path) >= 2 && isLetter(path[0]) && path[1] == ':'
}

func isLetter(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

// Backend is the SQLite store. It is safe for concurrent use.
type Backend struct {
	// reads serves read transactions.
	reads *sql.DB
	// writes serves write transactions, one at a time.
	writes *sql.DB
	// mu lets one writer at a time into the database from this process. A
	// memory database, whose readers share the writer's connection, takes
	// it for reads too.
	mu     sync.Mutex
	memory bool
	// dir is the absolute path of the directory the database file is in,
	// which Location tells of with the room left on its volume.
	dir    string
	closed atomic.Bool
}

// open opens the database at path and brings its schema up to date. A
// relative path is under the working directory as it is now, and the
// database is named by its absolute path from here on: SQLite takes a file
// URI with no authority behind its slash, and the directory the database is
// in is told of as absolute.
func open(ctx context.Context, path string, opt options) (*Backend, error) {
	isMemory := path == memory
	if !isMemory {
		if abs, err := filepath.Abs(path); err == nil {
			path = abs
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, errors.Wrapf(err, errors.Unavailable, "create the directory of %s", path)
		}
	}
	dsn := dsn(path, opt)
	writes, err := openPool(dsn, 1)
	if err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "open %s", path)
	}
	b := &Backend{writes: writes, reads: writes, memory: isMemory, dir: memory}
	if !isMemory {
		b.dir = filepath.Dir(path)
		// Readers get connections of their own, so that they never
		// queue behind a write, and a write never behind them.
		if b.reads, err = openPool(dsn, opt.maxOpenConns); err != nil {
			_ = writes.Close()
			return nil, errors.Wrapf(err, errors.Unavailable, "open %s for reading", path)
		}
	}
	if err := b.migrate(ctx); err != nil {
		_ = b.Close()
		return nil, err
	}
	return b, nil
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

// dsn is what the driver is given for the database at path.
func dsn(path string, opt options) string {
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

// Ping reports whether the backend can serve a query.
func (b *Backend) Ping(ctx context.Context) error {
	if b.closed.Load() {
		return store.ErrClosed()
	}
	return wrap(b.reads.PingContext(ctx))
}

// Capabilities says that the backend holds principals and says where it
// keeps its data.
func (b *Backend) Capabilities() store.Capabilities {
	return store.Capabilities{Principals: true, Location: true}
}

// Close closes the database. A memory database is gone afterwards; a file
// keeps everything committed to it.
func (b *Backend) Close() error {
	if b.closed.Swap(true) {
		return nil
	}
	// A file's WAL is folded into the file first, so that a copy of the
	// file alone is complete. A database that is still busy is left as it
	// is: the WAL is read back at the next open.
	_, _ = b.writes.Exec(`pragma wal_checkpoint(truncate)`)
	err := b.writes.Close()
	if b.reads != b.writes {
		err = stderrors.Join(err, b.reads.Close())
	}
	return wrap(err)
}

// wrap gives a driver failure its code. A database that is locked by another
// process may free up, so it is Unavailable; a cancelled context is returned
// as it is, so that the caller can tell a timeout from a fault.
func wrap(err error) error {
	switch {
	case err == nil:
		return nil
	case stderrors.Is(err, context.Canceled), stderrors.Is(err, context.DeadlineExceeded):
		return err
	default:
		return errors.Wrap(err, errors.Unavailable)
	}
}

// closedErr reports whether the backend has been closed.
func (b *Backend) closedErr() error {
	if b.closed.Load() {
		return store.ErrClosed()
	}
	return nil
}
