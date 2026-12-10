package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// logPool holds the files of the streams' logs: those that are open at the
// moment, and how one is made and is done away with.
//
// A file is opened the first time a call needs it and kept for the next one.
// What has gone unused for longer than the idle timeout is closed, and so is
// the least recently used file whenever more are open than the limit: a
// broker with hundreds of streams holds a few connections and a page cache a
// file, and cannot hold every stream's. A storage that is only in memory
// never closes one, as its file could not be opened again.
type logPool struct {
	// catalog says whether a stream is still there when a file is to be
	// made for it.
	catalog *database
	// dir is where the files are. It is empty for a storage that is only
	// in memory, which keeps no files.
	dir string
	opt options

	mu   sync.Mutex
	open map[domain.ID]*openLog
	// written, when it is set, is told the name of a stream whose file a
	// write transaction has committed to: it is what makes what the backend
	// remembers of the stream's watermarks stale.
	written func(name string)
}

// openLog is a stream's file while it is open.
type openLog struct {
	id domain.ID
	// db is the file's database, and err why there is none, once ready is
	// closed.
	db    *database
	err   error
	ready chan struct{}
	// users is how many calls hold the file.
	users int
	// used is when a call last let go of it.
	used time.Time
	// keep says the file stays open for the next call once nobody holds
	// it. A call that only looks at many streams, as a round of fetches
	// does, keeps none of them open by itself.
	keep bool
	// gone says the stream is deleted: the file is closed and removed once
	// nobody holds it.
	gone bool
}

// stream is what the catalog says of a stream whose log is to be worked on:
// the file that keeps it, and how many partitions it has.
type stream struct {
	id         domain.ID
	name       string
	partitions int32
}

func newLogPool(catalog *database, dir string, opt options) *logPool {
	return &logPool{catalog: catalog, dir: dir, opt: opt, open: map[domain.ID]*openLog{}}
}

// openCount is how many stream files are open now.
func (p *logPool) openCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.open)
}

// logFileSuffix ends the name of a stream's file.
const logFileSuffix = ".db"

// file is where a stream's log is kept, when it is kept in a file.
func (p *logPool) file(id domain.ID) string {
	return filepath.Join(p.dir, id.String()+logFileSuffix)
}

// hold gives a call the file of a stream's log, and what the call defers to
// when it is done with it. A call that keeps the file leaves it open for the
// next one; any other has it closed once nobody holds it, unless a call that
// keeps it came meanwhile.
//
// A file is made when it is not there. It is made behind a stream the catalog
// has: the stream is looked up again first, as the call heard of it before
// and it may be deleted since. A file made for a stream that is no more would
// be nobody's, with the call's records in it.
func (p *logPool) hold(ctx context.Context, s stream, keep bool) (*database, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	p.mu.Lock()
	e, ok := p.open[s.id]
	if !ok {
		// The first call in a while makes the file. Others that come
		// meanwhile wait for it rather than each make one.
		e = &openLog{id: s.id, ready: make(chan struct{}), users: 1, keep: keep}
		p.open[s.id] = e
		p.mu.Unlock()
		db, err := p.make(ctx, s)
		e.db, e.err = db, err
		close(e.ready)
		if err != nil {
			p.mu.Lock()
			if p.open[s.id] == e {
				delete(p.open, s.id)
			}
			p.mu.Unlock()
			p.release(e)
			return nil, nil, err
		}
		return db, func() { p.release(e) }, nil
	}
	e.users++
	if keep {
		e.keep = true
	}
	p.mu.Unlock()
	select {
	case <-e.ready:
	case <-ctx.Done():
		p.release(e)
		return nil, nil, ctx.Err()
	}
	if e.err != nil {
		p.release(e)
		return nil, nil, e.err
	}
	return e.db, func() { p.release(e) }, nil
}

// holdExisting gives a call the file of a stream's log only if it already
// exists, without keeping it open afterwards. A stream whose file has not been
// made yet has nothing to reclaim or measure, and should not get an empty file
// from a walk over the storage.
func (p *logPool) holdExisting(ctx context.Context, s stream) (*database, func(), bool, error) {
	p.mu.Lock()
	_, open := p.open[s.id]
	p.mu.Unlock()
	if !open {
		if p.dir == "" {
			// A memory storage's streams live only while they are in the pool.
			return nil, nil, false, nil
		}
		if _, err := os.Stat(p.file(s.id)); stderrors.Is(err, os.ErrNotExist) {
			return nil, nil, false, nil
		}
	}
	db, done, err := p.hold(ctx, s, false)
	if err != nil {
		return nil, nil, false, err
	}
	return db, done, true, nil
}

// make opens a stream's file, making it if it is not there yet, with every
// partition the stream has in it.
func (p *logPool) make(ctx context.Context, s stream) (*database, error) {
	if err := p.thereStill(ctx, s.id); err != nil {
		return nil, err
	}
	if p.dir != "" {
		// The directory may have gone since the storage was opened.
		if err := os.MkdirAll(p.dir, 0o755); err != nil {
			return nil, errors.Wrapf(err, errors.Unavailable, "the directory of the streams' files %s", p.dir)
		}
	}
	db, err := openDatabase(p.path(s.id), p.opt, streamCacheKiB)
	if err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "open the log of stream %q", s.name)
	}
	if p.written != nil {
		db.changed = func() { p.written(s.name) }
	}
	if err := migrateLog(ctx, db); err != nil {
		_ = db.close()
		return nil, err
	}
	if err := makePartitions(ctx, db, s.partitions); err != nil {
		_ = db.close()
		return nil, err
	}
	if logMade != nil {
		logMade()
	}
	return db, nil
}

// logMade, when it is set, is called once a stream's file is made ready for
// the calls that asked for it. It is for a test, which counts how often a
// stream's file is opened.
var logMade func()

// path is where a stream's log is kept: its file, or, when the storage is
// only in this process, a memory database of the stream's own, which lives as
// long as it is open.
func (p *logPool) path(id domain.ID) string {
	if p.dir == "" {
		return memory
	}
	return p.file(id)
}

// thereStill fails with errors.UnknownStream when the catalog no longer has
// the stream.
func (p *logPool) thereStill(ctx context.Context, id domain.ID) error {
	var name string
	return query(ctx, p.catalog, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `select name from streams where id = ?`, id[:]).Scan(&name)
		if stderrors.Is(err, sql.ErrNoRows) {
			return errors.New(errors.UnknownStream, "stream with id %s", id)
		}
		return wrap(err)
	})
}

// release notes that a call is done with a stream's file. A file nobody holds
// is closed when no call asked to keep it, and removed as well when its
// stream is deleted. What else has gone idle is looked at here, as this is
// when a file stops being used.
func (p *logPool) release(e *openLog) {
	p.mu.Lock()
	e.users--
	e.used = time.Now()
	done := e.users == 0 && (e.gone || !e.keep)
	if done && !e.gone {
		// A deleted stream's file was taken out when it was forgotten.
		delete(p.open, e.id)
	}
	p.mu.Unlock()
	if done {
		p.retire(e)
		return
	}
	p.tidy()
}

// retire closes a file nobody holds, and removes it when its stream is
// deleted. A file that cannot be removed now, as Windows holds one that
// another has open, is left for the next open to sweep.
func (p *logPool) retire(e *openLog) {
	if e.db != nil {
		_ = e.db.close()
	}
	if e.gone {
		p.remove(e.id)
	}
}

// tidy closes the files that no call holds and need not stay open: the least
// recently used ones while more are open than the limit, and those unused for
// longer than the idle timeout.
func (p *logPool) tidy() {
	if p.dir == "" {
		// A memory storage's file cannot be opened again.
		return
	}
	p.mu.Lock()
	var retired []*openLog
	for len(p.open) > p.opt.maxOpenStreams {
		e := p.leastRecentlyUsed()
		if e == nil {
			// Everything open is in use.
			break
		}
		delete(p.open, e.id)
		retired = append(retired, e)
	}
	if p.opt.streamIdleTimeout > 0 {
		stale := time.Now().Add(-p.opt.streamIdleTimeout)
		for id, e := range p.open {
			if e.users == 0 && e.used.Before(stale) {
				delete(p.open, id)
				retired = append(retired, e)
			}
		}
	}
	p.mu.Unlock()
	for _, e := range retired {
		p.retire(e)
	}
}

// leastRecentlyUsed is the file no call holds that went unused earliest. It
// is called with the pool locked, and answers nil when every file is held.
func (p *logPool) leastRecentlyUsed() *openLog {
	var oldest *openLog
	for _, e := range p.open {
		if e.users > 0 {
			continue
		}
		if oldest == nil || e.used.Before(oldest.used) {
			oldest = e
		}
	}
	return oldest
}

// forget gives up the file of a stream that is deleted: it is closed and
// removed at once if no call holds it, and once the last call is done if one
// does. A call in flight finishes on the file, and what it wrote goes with
// it.
func (p *logPool) forget(id domain.ID) {
	p.mu.Lock()
	e, ok := p.open[id]
	if ok {
		delete(p.open, id)
		e.gone = true
	}
	p.mu.Unlock()
	switch {
	case !ok:
		// The stream's file may be there without ever having been
		// opened by this process.
		p.remove(id)
	case e.users == 0:
		p.retire(e)
	}
}

// logFileRemoved, when it is set, is called once a stream's file has been
// removed. It is for a test, which waits for a file to go once the call
// holding it is done.
var logFileRemoved func(domain.ID)

// remove removes a stream's file, and the WAL and its index that SQLite keeps
// beside it. What is not there is not an error: the last connection to close
// takes the other two itself.
func (p *logPool) remove(id domain.ID) {
	if p.dir == "" {
		return
	}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(p.file(id) + suffix)
	}
	if logFileRemoved != nil {
		logFileRemoved(id)
	}
}

// close closes every open file, and waits for the calls holding them.
func (p *logPool) close() error {
	p.mu.Lock()
	entries := slices.Collect(maps.Values(p.open))
	clear(p.open)
	p.mu.Unlock()
	var errs []error
	for _, e := range entries {
		// A file being made is made first: its connections are closed
		// with the rest's.
		<-e.ready
		if e.db != nil {
			errs = append(errs, e.db.close())
		}
	}
	return stderrors.Join(errs...)
}

// sweep removes the files of streams that are no more: a stream deleted
// whose file could not be removed, as Windows holds a file that is open, or a
// process that ended between the two. A file that cannot be removed now is
// left for the next open.
//
// The directory is listed before the catalog is read. A file is only made
// behind a stream the catalog has, so every file in the listing belongs to a
// stream that was there before the listing began, and the catalog, read after
// it, still has it unless it was deleted since: those are the files to go.
// The other way about, a stream made between the two would lose its file. A
// storage may be opened by the command line's user commands while a broker
// serves it, which is when that matters.
func (p *logPool) sweep(live func() (map[domain.ID]struct{}, error)) error {
	names, err := os.ReadDir(p.dir)
	if err != nil {
		return errors.Wrapf(err, errors.Unavailable, "read the directory of the streams' files %s", p.dir)
	}
	ids, err := live()
	if err != nil {
		return err
	}
	for _, name := range names {
		if id, ok := logID(name.Name()); ok {
			if _, ok := ids[id]; !ok {
				p.remove(id)
			}
		}
	}
	return nil
}

// logID reads the stream's id from the name of its file, or of the WAL or the
// index beside it. A name that is none of them says false.
func logID(name string) (domain.ID, bool) {
	for _, suffix := range []string{logFileSuffix, logFileSuffix + "-wal", logFileSuffix + "-shm"} {
		if stem, ok := strings.CutSuffix(name, suffix); ok {
			return parseUUID(stem)
		}
	}
	return domain.ID{}, false
}

// parseUUID reads an id as a stream's file is named by it: the hyphenated
// lowercase hex that domain.ID.String writes.
func parseUUID(s string) (domain.ID, bool) {
	var id domain.ID
	if len(s) != 36 {
		return id, false
	}
	n := 0
	for i := 0; i < len(s); i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if s[i] != '-' {
				return id, false
			}
			continue
		}
		var digit byte
		switch c := s[i]; {
		case '0' <= c && c <= '9':
			digit = c - '0'
		case 'a' <= c && c <= 'f':
			digit = c - 'a' + 10
		default:
			return id, false
		}
		if n%2 == 0 {
			id[n/2] = digit << 4
		} else {
			id[n/2] |= digit
		}
		n++
	}
	return id, true
}
