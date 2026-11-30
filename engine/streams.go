package engine

import (
	"context"
	stderrors "errors"
	"strings"
	"sync"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// MaxStreamNameLength is the longest name a stream may have.
const MaxStreamNameLength = 249

// internalPrefix starts the name of a stream the system owns, which is never
// created on demand.
const internalPrefix = "__"

// IsInternalStream says whether a stream is the system's own, which Kafka
// names with two underscores at the front. A protocol that tells of streams
// asks here rather than of the prefix itself, so that the rule is one.
func IsInternalStream(name string) bool {
	return strings.HasPrefix(name, internalPrefix)
}

// ValidateStreamName reports whether a name can be given to a stream. It may
// use letters, digits, dots, underscores and hyphens, and nothing else, and
// may not be "." or "..", which a file system reads as a directory.
func ValidateStreamName(name string) error {
	switch {
	case name == "":
		return errors.New(errors.InvalidStreamName, "the name is empty")
	case len(name) > MaxStreamNameLength:
		return errors.New(errors.InvalidStreamName, "the name is %d characters long, and may be at most %d", len(name), MaxStreamNameLength)
	case name == ".", name == "..":
		return errors.New(errors.InvalidStreamName, "the name is %q", name)
	}
	for i := 0; i < len(name); i++ {
		if c := name[i]; !isNameChar(c) {
			return errors.New(errors.InvalidStreamName, "the name has %q in it, at character %d", c, i+1)
		}
	}
	return nil
}

func isNameChar(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '.' || c == '_' || c == '-'
}

// CreateStreamRequest is a stream to create.
type CreateStreamRequest struct {
	// Name is the stream's name.
	Name string
	// Partitions is how many partitions to give it. Zero gives it the
	// engine's default.
	Partitions int32
	// Config holds the configuration entries to set on it. Every entry
	// the engine reads must make sense to it; the others are stored as
	// they are.
	Config map[string]string
}

// CreateStream creates a stream. It fails with errors.InvalidStreamName,
// errors.InvalidPartitionCount or errors.InvalidConfig for a request it cannot
// take, and with errors.StreamExists when a stream of that name is there.
func (e *Engine) CreateStream(ctx context.Context, req CreateStreamRequest) (domain.Stream, error) {
	if err := ValidateStreamName(req.Name); err != nil {
		return domain.Stream{}, err
	}
	partitions := req.Partitions
	if partitions == 0 {
		partitions = e.cfg.DefaultPartitions
	}
	if partitions < 0 {
		return domain.Stream{}, errors.New(errors.InvalidPartitionCount, "%d partitions", partitions)
	}
	settings, err := e.parseSettings(req.Config)
	if err != nil {
		return domain.Stream{}, err
	}
	defer e.locks.take(req.Name)()
	stream, err := e.store.CreateStream(ctx, domain.NewStream{Name: req.Name, Partitions: partitions, Config: req.Config})
	if err != nil {
		return domain.Stream{}, err
	}
	e.cache.put(req.Name, settings)
	// A stream made anew under a name is not where compaction left it.
	e.compacted.forgetStream(req.Name)
	return stream, nil
}

// DeleteStream removes a stream with its records.
func (e *Engine) DeleteStream(ctx context.Context, name string) error {
	defer e.locks.take(name)()
	err := e.store.DeleteStream(ctx, name)
	e.cache.remove(name)
	e.compacted.forgetStream(name)
	return err
}

// GetStream returns a stream, or errors.UnknownStream.
func (e *Engine) GetStream(ctx context.Context, name string) (domain.Stream, error) {
	return e.store.GetStream(ctx, name)
}

// GetStreamByID returns the stream with an ID, or errors.UnknownStream.
func (e *Engine) GetStreamByID(ctx context.Context, id domain.ID) (domain.Stream, error) {
	return e.store.GetStreamByID(ctx, id)
}

// ListStreams returns the named streams in the order asked for, leaving out
// those that do not exist. With no names it returns every stream.
func (e *Engine) ListStreams(ctx context.Context, names []string) ([]domain.Stream, error) {
	return e.store.ListStreams(ctx, names)
}

// EnsureStreams returns the named streams, creating those that do not exist
// when the engine is set to create streams on demand. It is what a request
// for metadata calls: a client that asks after a stream nobody has made gets
// it, with the engine's default partitions, rather than an error.
//
// A stream the system owns, whose name starts with "__", is never created on
// demand, nor is one whose name a stream cannot have. Both are left out, as
// they would be by ListStreams.
func (e *Engine) EnsureStreams(ctx context.Context, names []string) ([]domain.Stream, error) {
	if !e.cfg.AutoCreateStreams {
		return e.ListStreams(ctx, names)
	}
	existing, err := e.ListStreams(ctx, names)
	if err != nil {
		return nil, err
	}
	have := make(map[string]struct{}, len(existing))
	for _, stream := range existing {
		have[stream.Name] = struct{}{}
	}
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		_, exists := have[name]
		if exists || !canCreateOnDemand(name) {
			continue
		}
		if _, err := e.CreateStream(ctx, CreateStreamRequest{Name: name}); err != nil && !stderrors.Is(err, errors.StreamExists) {
			// A stream that could not be made is the caller's to
			// know: answering with a list that leaves it out would
			// look like it never existed.
			return nil, err
		}
	}
	return e.ListStreams(ctx, names)
}

// canCreateOnDemand reports whether a stream of that name may be made
// because a client asked for it.
func canCreateOnDemand(name string) bool {
	return ValidateStreamName(name) == nil && !strings.HasPrefix(name, internalPrefix)
}

// StreamConfig returns the configuration entries set on a stream. It fails
// with errors.UnknownStream.
func (e *Engine) StreamConfig(ctx context.Context, name string) (map[string]string, error) {
	return e.store.GetStreamConfig(ctx, name)
}

// AlterStreamConfig applies changes to a stream's configuration, and returns
// the configuration as it is afterwards. It fails with errors.InvalidConfig
// when an entry the engine reads would not make sense afterwards, and
// changes nothing. It fails with errors.UnknownStream.
func (e *Engine) AlterStreamConfig(ctx context.Context, name string, ops []domain.ConfigOp) (map[string]string, error) {
	// The settings are worked out from the configuration as it will be,
	// and no reader of the same stream may cache the old value between
	// the read and the write.
	defer e.locks.take(name)()

	current, err := e.store.GetStreamConfig(ctx, name)
	if err != nil {
		return nil, err
	}
	_, err = e.parseSettings(applyOps(current, ops))
	if err != nil {
		return nil, err
	}
	config, err := e.store.AlterStreamConfig(ctx, name, ops)
	e.cache.remove(name)
	return config, err
}

// streamLocks holds the lock of one stream's configuration, for as long as a
// request holds it or waits for it. A name that nobody asks for holds nothing,
// whichever name it is: a client may name any number of streams that are not
// there, and a lock per name that was never let go grew with them.
type streamLocks struct {
	mu   sync.Mutex
	held map[string]*streamLock
}

// streamLock is the lock of one stream's configuration, with how many
// requests hold it or wait for it.
type streamLock struct {
	mu sync.Mutex
	by int
}

// take holds the lock of the stream named, and returns what lets it go. It
// is safe to let go more than once.
func (l *streamLocks) take(name string) func() {
	l.mu.Lock()
	lock, ok := l.held[name]
	if !ok {
		lock = &streamLock{}
		if l.held == nil {
			l.held = map[string]*streamLock{}
		}
		l.held[name] = lock
	}
	lock.by++
	l.mu.Unlock()

	lock.mu.Lock()
	var once sync.Once
	return func() {
		once.Do(func() {
			lock.mu.Unlock()
			l.mu.Lock()
			lock.by--
			if lock.by == 0 {
				// The last one done with it takes it out of the
				// table: a name is kept for no longer than it is
				// asked for.
				delete(l.held, name)
			}
			l.mu.Unlock()
		})
	}
}

// taken is how many streams are locked right now. It is for a test.
func (l *streamLocks) taken() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.held)
}

// applyOps returns the configuration as it is once the changes are applied
// to it.
func applyOps(config map[string]string, ops []domain.ConfigOp) map[string]string {
	next := make(map[string]string, len(config)+len(ops))
	for name, value := range config {
		next[name] = value
	}
	for _, op := range ops {
		switch op.Op {
		case domain.ConfigSet:
			next[op.Name] = op.Value
		case domain.ConfigDelete:
			delete(next, op.Name)
		}
	}
	return next
}

// settingsOf returns a stream's settings, reading them from the backend the
// first time they are asked for, and again after a change made through the
// engine.
func (e *Engine) settingsOf(ctx context.Context, name string) (streamSettings, error) {
	defer e.locks.take(name)()
	if s, ok := e.cache.get(name); ok {
		return s, nil
	}
	if _, err := e.store.GetStream(ctx, name); err != nil {
		return streamSettings{}, err
	}
	config, err := e.store.GetStreamConfig(ctx, name)
	if err != nil {
		return streamSettings{}, err
	}
	s, err := e.parseSettings(config)
	if err != nil {
		return streamSettings{}, errors.Wrapf(err, errors.InvalidConfig, "stream %q", name)
	}
	e.cache.put(name, s)
	return s, nil
}

// streamCache holds the settings of streams that were read from the backend,
// so that producing to a stream does not read them for every batch.
//
// The engine drops a stream's settings whenever it changes the stream through
// itself. A change made behind its back, by another process on the same
// backend, is not noticed. That is the engine's contract with a storage,
// which ARCHITECTURE.md states: one broker process to a storage.
type streamCache struct {
	mu     sync.RWMutex
	byName map[string]streamSettings
}

func newStreamCache() streamCache {
	return streamCache{byName: map[string]streamSettings{}}
}

func (c *streamCache) get(name string) (streamSettings, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	s, ok := c.byName[name]
	return s, ok
}

func (c *streamCache) put(name string, s streamSettings) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byName[name] = s
}

func (c *streamCache) remove(name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.byName, name)
}

// drop forgets a stream's settings. It is called with the lock held.
func (c *streamCache) drop(name string) {
	delete(c.byName, name)
}

// ValidateStreamConfig reports whether the engine could make sense of a
// stream's configuration, were it set: every entry the engine reads has to
// hold a value it can take. It fails with errors.InvalidConfig. An entry the
// engine does not read is taken as it is.
func (e *Engine) ValidateStreamConfig(config map[string]string) error {
	_, err := e.parseSettings(config)
	return err
}
