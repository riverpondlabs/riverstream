// Package sqlite is the storage backend that keeps logs in SQLite databases.
//
// The broker picks it with a URL:
//
//	sqlite:data/riverstream.db                    a file, relative to the working directory
//	sqlite:///var/lib/riverstream/riverstream.db  a file, by absolute path
//	sqlite:D:/data/riverstream.db                 a file, by absolute path on Windows
//	sqlite::memory:                               a storage that lives only in this process
//
// The URL's query carries options. An option the backend does not know is an
// error, so that a typo is found at start rather than ignored:
//
//	busy_timeout         5s      how long a write waits for another process's lock
//	synchronous          normal  how surely a commit survives: off, normal or full
//	max_open_conns       8       how many connections serve one database's reads at once
//	max_open_streams     128     how many streams' files are open at once
//	stream_idle_timeout  5m      how long a stream's file stays open without being used
//
// The file the URL names is the catalog: which streams there are, the consumer
// groups and the positions they committed, the users and the settings. A
// stream's log is a file of its own, beside the catalog in a directory named
// after it (riverstream.db.streams), made the first time the stream is used.
// Deleting a stream is removing its file, which gives its room back at once,
// and what is done to one stream's log holds up no other. A storage that is
// only in memory keeps a memory database for the catalog and one for each
// stream.
//
// Every database runs in WAL mode, so that readers never wait for the writer.
// A file has a connection of its own for writes, so that a writer never waits
// behind the readers for one; there is one writer at a time, which takes the
// database's write lock as its transaction begins, before its first
// statement. A memory database lives in a single connection, which readers
// and the writer take turns on.
//
// The catalog's schema is created by migrations, each one a file in
// migrations/, and a stream's file by those in logmigrations/. A database
// written by a later version of riverstream, with migrations this one does
// not have, is refused rather than damaged. One written by a version that
// kept every log in the catalog's own file is refused unless it holds no
// stream: this version does not move logs into their files.
package sqlite

import (
	"context"
	stderrors "errors"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// Scheme is the URL scheme the backend serves.
const Scheme = "sqlite"

// Options and their defaults.
const (
	defaultBusyTimeout       = 5 * time.Second
	defaultMaxOpenConns      = 8
	defaultMaxOpenStreams    = 128
	defaultStreamIdleTimeout = 5 * time.Minute

	// streamCacheKiB is the page cache a connection to a stream's file
	// keeps. A stream's file is one of many: at SQLite's own two mebibytes a
	// connection, the streams that are open would hold more than a small
	// broker has to give. What a read walks is a few pages of batch heads,
	// and the records themselves are read past the cache, so a small one
	// costs little.
	streamCacheKiB = 512
)

// streamsSuffix ends the name of the directory the streams' files are in,
// which is beside the catalog and named after it.
const streamsSuffix = ".streams"

var synchronousLevels = []string{"off", "normal", "full"}

// memory is the path of a database that lives only in this process.
const memory = ":memory:"

// Factory opens the backend, as store.Registry wants.
func Factory(ctx context.Context, opt store.Options) (store.Store, error) {
	parsed, path, err := parseOptions(opt.URL)
	if err != nil {
		return nil, err
	}
	return open(ctx, path, parsed)
}

// Open opens the storage at path, a file or ":memory:", with the default
// options.
func Open(ctx context.Context, path string) (store.Store, error) {
	return open(ctx, path, defaultOptions())
}

// options are what a storage is opened with.
type options struct {
	busyTimeout       time.Duration
	synchronous       string
	maxOpenConns      int
	maxOpenStreams    int
	streamIdleTimeout time.Duration
}

func defaultOptions() options {
	return options{
		busyTimeout:       defaultBusyTimeout,
		synchronous:       "normal",
		maxOpenConns:      defaultMaxOpenConns,
		maxOpenStreams:    defaultMaxOpenStreams,
		streamIdleTimeout: defaultStreamIdleTimeout,
	}
}

// optionNames are the options a URL may carry, for the error that says one is
// not known.
var optionNames = []string{"busy_timeout", "synchronous", "max_open_conns", "max_open_streams", "stream_idle_timeout"}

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
		case "max_open_streams":
			var n int
			n, err = strconv.Atoi(values[0])
			if err == nil && n < 1 {
				err = errors.New(errors.InvalidArgument, "it is %d, and must be at least 1", n)
			}
			opt.maxOpenStreams = n
		case "stream_idle_timeout":
			opt.streamIdleTimeout, err = time.ParseDuration(values[0])
			if err == nil && opt.streamIdleTimeout < 0 {
				err = errors.New(errors.InvalidArgument, "it is %s, and must not be negative; zero keeps every stream's file open", values[0])
			}
		default:
			err = errors.New(errors.InvalidArgument, "it is not an option; the options are %s", strings.Join(optionNames, ", "))
		}
		if err != nil {
			return opt, "", errors.Wrapf(err, errors.InvalidArgument, "SQLite option %q", key)
		}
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
	// catalog is the database the URL names: which streams there are, the
	// groups and the positions they committed, the users and the settings.
	catalog *database
	// logs are the streams' files, the ones open at the moment.
	logs *logPool
	// marks is where the streams' logs are, as the backend remembers them.
	marks *marks
	opt   options
	// dir is the absolute path of the directory the catalog is in, which
	// Location tells of with the room left on its volume.
	dir string
	// memory says the storage is only in this process.
	memory bool
	closed atomic.Bool
}

// open opens the storage at path and brings its schema up to date. A
// relative path is under the working directory as it is now, and the
// database is named by its absolute path from here on: SQLite takes a file
// URI with no authority behind its slash, and the directory the database is
// in is told of as absolute.
func open(ctx context.Context, path string, opt options) (*Backend, error) {
	streams := ""
	if path != memory {
		if abs, err := filepath.Abs(path); err == nil {
			path = abs
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, errors.Wrapf(err, errors.Unavailable, "create the directory of %s", path)
		}
		streams = path + streamsSuffix
		if err := os.MkdirAll(streams, 0o755); err != nil {
			return nil, errors.Wrapf(err, errors.Unavailable, "create the directory of the streams' files %s", streams)
		}
	}
	catalog, err := openDatabase(path, opt, 0)
	if err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "open %s", path)
	}
	b := &Backend{catalog: catalog, logs: newLogPool(catalog, streams, opt), marks: newMarks(), opt: opt, memory: path == memory}
	b.logs.written = b.marks.written
	if !b.memory {
		b.dir = filepath.Dir(path)
	}
	if err := b.migrate(ctx); err != nil {
		_ = b.Close()
		return nil, err
	}
	if !b.memory {
		if err := b.sweep(ctx); err != nil {
			_ = b.Close()
			return nil, err
		}
	}
	return b, nil
}

// OpenLogFiles is how many stream log files the backend holds open now.
func (b *Backend) OpenLogFiles() int {
	return b.logs.openCount()
}

// Ping reports whether the backend can serve a query.
func (b *Backend) Ping(ctx context.Context) error {
	if b.closed.Load() {
		return store.ErrClosed()
	}
	return wrap(b.catalog.reads.PingContext(ctx))
}

// Close closes the storage. A memory storage is gone afterwards; a file keeps
// everything committed to it. It is safe to call more than once.
func (b *Backend) Close() error {
	if b.closed.Swap(true) {
		return nil
	}
	// The streams' files go first, each with its WAL folded into it, and
	// the catalog's last, as it was the first.
	err := b.logs.close()
	return wrap(stderrors.Join(err, b.catalog.close()))
}

// closedErr reports whether the backend has been closed.
func (b *Backend) closedErr() error {
	if b.closed.Load() {
		return store.ErrClosed()
	}
	return nil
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
