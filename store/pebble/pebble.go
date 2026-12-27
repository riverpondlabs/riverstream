// Package pebble is the storage backend that keeps a log in a Pebble store:
// a log-structured store in a directory, made for logs that outgrow what a
// single file takes in.
//
// The broker picks it with a URL:
//
//	pebble:data/riverstream              a directory, relative to the working directory
//	pebble:///var/lib/riverstream/stream a directory, by absolute path
//	pebble:D:/data/riverstream           a directory, by absolute path on Windows
//
// The URL's query carries options. An option the backend does not know is an
// error, so that a typo is found at start rather than ignored:
//
//	sync      false  whether a commit is flushed to the disk before it returns
//	cache     8MiB   the room the block cache may take
//	memtable  4MiB   the room a memory table takes before it is written out
//
// A commit that is not flushed survives the end of a process, but may be lost
// with the power. That is the default, as it is of the SQLite backend.
//
// A method is one batch of writes, which Pebble applies in whole or not at
// all, and a reader sees the store as it was when it began. Writes take
// turns: one at a time reads what it needs and commits, so that what it read
// is what it wrote over.
//
// A store is held by the one process that opened it, until the process closes
// it. A second process is refused rather than let two brokers serve one
// storage, so the command line's user commands are run while the broker is
// stopped.
package pebble

import (
	"context"
	stderrors "errors"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// Scheme is the URL scheme the backend serves.
const Scheme = "pebble"

// Options and their defaults.
const (
	defaultCacheSize    = 8 << 20
	defaultMemTableSize = 4 << 20
)

// pingKey is a key no record is at, which answers a read as little as one
// can: every record is under a letter, and this is none of them.
var pingKey = []byte{0}

// Factory opens the backend, as store.Registry wants.
func Factory(ctx context.Context, opt store.Options) (store.Store, error) {
	options, dir, err := parseOptions(opt.URL)
	if err != nil {
		return nil, err
	}
	return open(ctx, dir, options)
}

// Open opens the store in dir, creating the directory, with the default
// options.
func Open(ctx context.Context, dir string) (store.Store, error) {
	return open(ctx, dir, defaultOptions())
}

// options are what a store is opened with.
type options struct {
	// sync flushes every commit to the disk before it returns.
	sync bool
	// cacheSize is the room the block cache may take.
	cacheSize int64
	// memTableSize is the room a memory table takes before it is written out.
	memTableSize uint64
}

func defaultOptions() options {
	return options{cacheSize: defaultCacheSize, memTableSize: defaultMemTableSize}
}

// parseOptions reads the directory and the options from a URL.
func parseOptions(u *url.URL) (options, string, error) {
	opt := defaultOptions()
	dir := u.Opaque
	if dir == "" {
		if u.Host != "" {
			return opt, "", errors.New(errors.InvalidArgument, "the Pebble URL names the host %q; write the path after pebble: without //, as in pebble:data/riverstream", u.Host)
		}
		dir = u.Path
		// In pebble:///D:/data, the slash is part of the URL form and
		// not of the path.
		if isDrivePath(strings.TrimPrefix(dir, "/")) {
			dir = dir[1:]
		}
	}
	if dir == "" {
		return opt, "", errors.New(errors.InvalidArgument, "the Pebble URL names no directory")
	}
	for key, values := range u.Query() {
		if len(values) != 1 {
			return opt, "", errors.New(errors.InvalidArgument, "Pebble option %q is given %d times", key, len(values))
		}
		var err error
		switch key {
		case "sync":
			if values[0] != "true" && values[0] != "false" {
				err = errors.New(errors.InvalidArgument, "it is %q, and must be true or false", values[0])
			}
			opt.sync = values[0] == "true"
		case "cache":
			opt.cacheSize, err = parseSize(values[0])
		case "memtable":
			var size int64
			if size, err = parseSize(values[0]); err == nil {
				opt.memTableSize = uint64(size)
			}
		default:
			err = errors.New(errors.InvalidArgument, "it is not an option; the options are sync, cache and memtable")
		}
		if err != nil {
			return opt, "", errors.Wrapf(err, errors.InvalidArgument, "Pebble option %q", key)
		}
	}
	return opt, dir, nil
}

// sizeUnits are what a size may end in. The decimal units count in
// thousands, the binary ones in powers of two.
var sizeUnits = map[string]int64{
	"":    1,
	"b":   1,
	"kb":  1_000,
	"mb":  1_000_000,
	"gb":  1_000_000_000,
	"kib": 1 << 10,
	"mib": 1 << 20,
	"gib": 1 << 30,
}

// parseSize reads a size: a number of bytes, or one with a unit, as in 64MB
// or 1GiB.
func parseSize(s string) (int64, error) {
	end := strings.IndexFunc(s, func(r rune) bool { return r < '0' || r > '9' })
	if end < 0 {
		end = len(s)
	}
	n, err := strconv.ParseInt(s[:end], 10, 64)
	if err != nil || n <= 0 {
		return 0, errors.New(errors.InvalidArgument, "it is %q, and must be a number of bytes", s)
	}
	unit, ok := sizeUnits[strings.ToLower(s[end:])]
	if !ok {
		return 0, errors.New(errors.InvalidArgument, "it is %q, and its unit must be B, KB, MB, GB, KiB, MiB or GiB", s)
	}
	if n > math.MaxInt64/unit {
		return 0, errors.New(errors.InvalidArgument, "it is %q, which is too large", s)
	}
	return n * unit, nil
}

// isDrivePath reports whether a path starts with a Windows drive letter and
// a colon, as in D:/data.
func isDrivePath(path string) bool {
	return len(path) >= 2 && isLetter(path[0]) && path[1] == ':'
}

func isLetter(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

// Backend is the Pebble store. It is safe for concurrent use.
type Backend struct {
	db *pebble.DB
	// writeOpts is how a commit is made: flushed to the disk, or left to
	// the operating system.
	writeOpts *pebble.WriteOptions
	// mu is held for reading by every call, and for writing by Close, which
	// lets the calls in flight finish before the store is closed and refuses
	// the ones after. A call never takes it twice.
	mu sync.RWMutex
	// writeMu lets one writer at a time in: a writer reads what its method
	// needs, and no other writer commits in between.
	writeMu sync.Mutex
	// dir is the absolute path of the directory the store is kept in, which
	// Location tells of with the room left on its volume.
	dir    string
	closed atomic.Bool
}

// open opens the store in dir. A relative path is under the working
// directory as it is now, and the store is named by its absolute path from
// here on.
func open(ctx context.Context, dir string, opt options) (*Backend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "the directory of %s", dir)
	}
	if err = os.MkdirAll(abs, 0o755); err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "create the directory of %s", abs)
	}
	db, err := pebble.Open(abs, &pebble.Options{
		CacheSize:    opt.cacheSize,
		MemTableSize: opt.memTableSize,
		Logger:       storeLogger{},
	})
	if err != nil {
		// Pebble locks its directory. A lock that is taken says that the
		// store is served, by another process or by another handle in
		// this one.
		if locked(err) || strings.Contains(err.Error(), "lock held by current process") {
			return nil, errors.Wrapf(err, errors.Unavailable, "open %s, which is held by another process: a Pebble store is opened by one process at a time", abs)
		}
		return nil, errors.Wrapf(err, errors.Unavailable, "open %s", abs)
	}
	return &Backend{db: db, writeOpts: writeOptions(opt.sync), dir: abs}, nil
}

// writeOptions are how a commit is made.
func writeOptions(sync bool) *pebble.WriteOptions {
	if sync {
		return pebble.Sync
	}
	return pebble.NoSync
}

// Ping reports whether the store answers a read.
func (b *Backend) Ping(ctx context.Context) error {
	_, err := read(ctx, b, func(snap *pebble.Snapshot) (struct{}, error) {
		_, closer, err := snap.Get(pingKey)
		if closer != nil {
			_ = closer.Close()
		}
		if stderrors.Is(err, pebble.ErrNotFound) {
			return struct{}{}, nil
		}
		return struct{}{}, wrap(err)
	})
	return err
}

// Close closes the store. A call in flight finishes first; the calls after
// are refused.
func (b *Backend) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed.Swap(true) {
		return nil
	}
	return wrap(b.db.Close())
}

// closedErr reports whether the backend has been closed.
func (b *Backend) closedErr() error {
	if b.closed.Load() {
		return store.ErrClosed()
	}
	return nil
}

// ready reports whether the backend can take a call: that it is open, and
// that the context lives. It is called under mu.
func (b *Backend) ready(ctx context.Context) error {
	if err := b.closedErr(); err != nil {
		return err
	}
	return ctx.Err()
}

// wrap gives a store failure its code. A store that is busy or broken may
// recover, so it is Unavailable; a cancelled context is returned as it is,
// so that the caller can tell a timeout from a fault.
func wrap(err error) error {
	switch {
	case err == nil:
		return nil
	case stderrors.Is(err, pebble.ErrClosed):
		return store.ErrClosed()
	case stderrors.Is(err, context.Canceled), stderrors.Is(err, context.DeadlineExceeded):
		return err
	default:
		return errors.Wrap(err, errors.Unavailable)
	}
}

// storeLogger is what Pebble logs through: its ordinary life at debug, its
// failures as errors, and a fault it cannot go on with as a panic, where its
// own logger would end the process. It logs to slog's default, as the broker
// does when it is given no logger of its own.
type storeLogger struct{}

func (storeLogger) Infof(format string, args ...any) {
	slog.Debug("pebble: " + fmt.Sprintf(format, args...))
}

func (storeLogger) Errorf(format string, args ...any) {
	slog.Error("pebble: " + fmt.Sprintf(format, args...))
}

func (storeLogger) Fatalf(format string, args ...any) {
	panic("pebble: " + fmt.Sprintf(format, args...))
}
