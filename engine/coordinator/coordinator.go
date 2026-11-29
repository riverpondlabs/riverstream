package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	stderrors "errors"
	"log/slog"
	"sync"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// Kafka's settings, which are the coordinator's defaults.
const (
	kafkaMinSessionTimeout     = 6 * time.Second
	kafkaMaxSessionTimeout     = 30 * time.Minute
	kafkaMaxRebalanceTimeout   = 5 * time.Minute
	kafkaInitialRebalanceDelay = 3 * time.Second
	kafkaMaxOffsetMetadata     = 4096
	kafkaEmptyGroupTTL         = 7 * 24 * time.Hour
)

// tickTimeout bounds how long a timer's look at a group may take.
const tickTimeout = 30 * time.Second

// Config is how a coordinator is set up. A zero field takes its default.
type Config struct {
	// InitialRebalanceDelay is how long an empty group waits for more
	// members before it first settles on an assignment for them. The
	// default is 3 seconds, which is Kafka's.
	InitialRebalanceDelay time.Duration
	// MinSessionTimeout and MaxSessionTimeout bound the session timeout a
	// member may ask for. A member asking for one outside them is refused.
	// The defaults are 6 seconds and 30 minutes, which are Kafka's.
	MinSessionTimeout time.Duration
	MaxSessionTimeout time.Duration
	// MaxRebalanceTimeout bounds the time a rebalance may take, however
	// long a member asks for. A member asking for more has its time cut to
	// this. The default is 5 minutes, Kafka's max.poll.interval.ms.
	MaxRebalanceTimeout time.Duration
	// MaxOffsetMetadata is how many characters a committed position may
	// carry as its note. The default is 4096, which is Kafka's.
	MaxOffsetMetadata int
	// EmptyGroupTTL is how long a group that has no member is kept before
	// it is forgotten, if nothing joins it in that time. A group that
	// committed positions keeps them: forgetting the group forgets the
	// positions with it, as Kafka does. The default is 7 days, which is
	// Kafka's; a negative one keeps an empty group for good.
	EmptyGroupTTL time.Duration
	// Logger is where the coordinator logs. The default is slog.Default.
	Logger *slog.Logger
}

// DefaultConfig returns the config a coordinator gets when every field is
// zero.
func DefaultConfig() Config {
	return Config{
		InitialRebalanceDelay: kafkaInitialRebalanceDelay,
		MinSessionTimeout:     kafkaMinSessionTimeout,
		MaxSessionTimeout:     kafkaMaxSessionTimeout,
		MaxRebalanceTimeout:   kafkaMaxRebalanceTimeout,
		MaxOffsetMetadata:     kafkaMaxOffsetMetadata,
		EmptyGroupTTL:         kafkaEmptyGroupTTL,
	}
}

// withDefaults returns the config with every zero field set to its default.
func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.InitialRebalanceDelay == 0 {
		c.InitialRebalanceDelay = d.InitialRebalanceDelay
	}
	if c.MinSessionTimeout == 0 {
		c.MinSessionTimeout = d.MinSessionTimeout
	}
	if c.MaxSessionTimeout == 0 {
		c.MaxSessionTimeout = d.MaxSessionTimeout
	}
	if c.MaxRebalanceTimeout == 0 {
		c.MaxRebalanceTimeout = d.MaxRebalanceTimeout
	}
	if c.MaxOffsetMetadata == 0 {
		c.MaxOffsetMetadata = d.MaxOffsetMetadata
	}
	if c.EmptyGroupTTL == 0 {
		c.EmptyGroupTTL = d.EmptyGroupTTL
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Validate reports what is wrong with the config, if anything.
func (c Config) Validate() error {
	switch {
	case c.InitialRebalanceDelay < 0:
		return stderrors.New("coordinator: InitialRebalanceDelay is negative")
	case c.MinSessionTimeout < 0, c.MaxSessionTimeout < 0:
		return stderrors.New("coordinator: a session timeout limit is negative")
	case c.MinSessionTimeout > c.MaxSessionTimeout:
		return stderrors.New("coordinator: MinSessionTimeout is above MaxSessionTimeout")
	case c.MaxRebalanceTimeout < 0:
		return stderrors.New("coordinator: MaxRebalanceTimeout is negative")
	case c.MaxOffsetMetadata < 0:
		return stderrors.New("coordinator: MaxOffsetMetadata is negative")
	}
	return nil
}

// Coordinator runs the consumer groups of a broker. It is safe for
// concurrent use.
type Coordinator struct {
	cfg     Config
	log     *slog.Logger
	groups  store.GroupStore
	offsets store.OffsetStore

	// newID makes the id of a member that has none.
	newID func(clientID string) string

	// done is closed by Close, which ends the waits of every request the
	// coordinator is holding and stops every group's timer.
	done      chan struct{}
	closeOnce sync.Once

	// mu guards byName and loading.
	mu      sync.Mutex
	byName  map[string]*group
	loading map[string]*loadCall
}

// loadCall is one group being read from the backend, which every request for
// the same group waits on rather than reading it again.
type loadCall struct {
	done chan struct{}
	g    *group
	err  error
}

// New returns a coordinator over the groups and committed positions of a
// backend.
func New(cfg Config, groups store.GroupStore, offsets store.OffsetStore) (*Coordinator, error) {
	if groups == nil || offsets == nil {
		return nil, stderrors.New("coordinator: New needs a group store and an offset store")
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Coordinator{
		cfg:     cfg,
		log:     cfg.Logger,
		groups:  groups,
		offsets: offsets,
		newID:   newMemberID,
		done:    make(chan struct{}),
		byName:  map[string]*group{},
		loading: map[string]*loadCall{},
	}, nil
}

// Config returns the coordinator's configuration, with its defaults filled
// in.
func (c *Coordinator) Config() Config {
	return c.cfg
}

// Close ends what the coordinator has in hand: every request a group is
// holding is answered with errs.Unavailable, and every group's timer is
// stopped, so that nothing writes to a backend the broker is closing. The
// groups stay as the backend has them, where a restart finds them.
//
// Close is safe to call more than once, and before the coordinator has
// served anything.
func (c *Coordinator) Close() {
	c.closeOnce.Do(func() {
		close(c.done)
		c.mu.Lock()
		groups := make([]*group, 0, len(c.byName))
		for _, g := range c.byName {
			groups = append(groups, g)
		}
		// The groups are forgotten, so that a request made after Close
		// reads the backend again rather than a state Close has left.
		c.byName = map[string]*group{}
		c.mu.Unlock()
		for _, g := range groups {
			g.mu.Lock()
			if g.timer != nil {
				g.timer.Stop()
				g.timer = nil
			}
			// What a group was holding is let go with the backend's
			// own answer for a call after Close.
			for w := range g.waiters {
				w.answer(store.ErrClosed())
				g.finish(w)
			}
			g.mu.Unlock()
		}
	})
}

// group is a consumer group the coordinator has loaded, with what a request
// needs to run against it.
type group struct {
	name string
	// rec is the group's record as it was last read from, or written to,
	// the backend.
	rec store.GroupRecord
	st  state
	// dirty says the state has changed in a way the backend has not been
	// told of, because a write failed.
	dirty bool
	// joinErr is why the last join phase ended in failure, if it did. The
	// members that were joining are told it in place of being told that
	// they are no longer of the group.
	joinErr error

	// mu lets one request at a time change the group. A request that waits
	// for other members gives the lock up while it waits.
	mu      sync.Mutex
	waiters map[*waiter]struct{}
	timer   *time.Timer
}

// enter returns the group with its lock held, for a request about it. The
// caller must unlock it. A group that does not exist is an error, unless
// create says to make it: a member joining makes the group it joins.
func (c *Coordinator) enter(ctx context.Context, name string, create bool) (*group, error) {
	if c.isClosed() {
		return nil, store.ErrClosed()
	}
	g, err := c.load(ctx, name, create)
	if err != nil {
		return nil, err
	}
	g.mu.Lock()
	return g, nil
}

// load returns the group, reading it from the backend the first time it is
// asked for. A read is done outside the map's lock, and requests for the same
// group wait on the read rather than starting another. A group read after
// Close is returned but not kept: Close has forgotten it, and a later read
// reads the backend again.
func (c *Coordinator) load(ctx context.Context, name string, create bool) (*group, error) {
	if closed := c.isClosed(); closed && create {
		return nil, store.ErrClosed()
	}
	c.mu.Lock()
	if g, ok := c.byName[name]; ok {
		c.mu.Unlock()
		return g, nil
	}
	if call, ok := c.loading[name]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.g, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.done:
			return nil, store.ErrClosed()
		}
	}
	call := &loadCall{done: make(chan struct{})}
	c.loading[name] = call
	c.mu.Unlock()

	g, err := c.readGroup(ctx, name, create)

	c.mu.Lock()
	nowClosed := c.isClosed()
	if err == nil && nowClosed && create {
		err = store.ErrClosed()
	}
	if err == nil && !nowClosed {
		if existing, ok := c.byName[name]; ok {
			g = existing
		} else {
			c.byName[name] = g
		}
	}
	delete(c.loading, name)
	call.g, call.err = g, err
	c.mu.Unlock()
	close(call.done)
	return g, err
}

// readGroup reads a group from the backend, making it when create says to
// and it is not there.
func (c *Coordinator) readGroup(ctx context.Context, name string, create bool) (*group, error) {
	rec, err := c.groups.GetGroup(ctx, name)
	if stderrors.Is(err, errors.UnknownGroup) && create {
		if rec, err = c.makeGroup(ctx, name); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	g := &group{name: name, rec: rec, waiters: map[*waiter]struct{}{}}
	if err := json.Unmarshal(rec.Detail, &g.st); err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "the stored state of consumer group %q", name)
	}
	// Every member starts over with a whole session: the coordinator's
	// memory of their heartbeats did not survive the restart.
	now := time.Now()
	for _, m := range g.st.Members {
		m.lastHeartbeat = now
	}
	return g, nil
}

// isClosed says whether Close has been called.
func (c *Coordinator) isClosed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// makeGroup stores a new, empty group, and returns its record. A group of
// the name made in the meantime is returned instead.
func (c *Coordinator) makeGroup(ctx context.Context, name string) (store.GroupRecord, error) {
	detail, err := json.Marshal(state{State: Empty})
	if err != nil {
		return store.GroupRecord{}, errors.Wrap(err, errors.Unavailable)
	}
	rec, err := c.groups.PutGroup(ctx, store.GroupRecord{Name: name, State: string(Empty), Detail: detail}, 0)
	var conflict *store.ConflictError
	if stderrors.As(err, &conflict) {
		return conflict.Current, nil
	}
	return rec, err
}

// evict forgets a group the backend no longer has, and stops its timer.
func (c *Coordinator) evict(g *group) {
	g.mu.Lock()
	if g.timer != nil {
		g.timer.Stop()
		g.timer = nil
	}
	g.mu.Unlock()
	c.mu.Lock()
	if c.byName[g.name] == g {
		delete(c.byName, g.name)
	}
	c.mu.Unlock()
}

// save writes the group's state to the backend over the version it read. It
// is called with the group locked.
//
// The write fails if another writer changed the group in the meantime. The
// coordinator then takes that writer's state for its own, and the request
// that was being served fails, to be retried by its client over the state
// there is now.
func (c *Coordinator) save(ctx context.Context, g *group) error {
	detail, err := json.Marshal(g.st)
	if err != nil {
		return errors.Wrapf(err, errors.Unavailable, "encode the state of consumer group %q", g.name)
	}
	rec := g.rec
	rec.Name, rec.ProtocolType, rec.State, rec.Detail = g.name, g.st.ProtocolType, string(g.st.State), detail
	saved, err := c.groups.PutGroup(ctx, rec, g.rec.Version)
	var conflict *store.ConflictError
	if stderrors.As(err, &conflict) {
		g.rec = conflict.Current
		g.rec.Name = g.name
		if decodeErr := json.Unmarshal(conflict.Current.Detail, &g.st); decodeErr != nil {
			return errors.Wrapf(decodeErr, errors.Unavailable, "the stored state of consumer group %q", g.name)
		}
		return errors.Wrapf(err, errors.Unavailable, "consumer group %q was changed by another writer", g.name)
	}
	if err != nil {
		return err
	}
	g.rec, g.dirty = saved, false
	return nil
}

// look settles what is due in the group by now, releases the requests it has
// answered, and sets the group's timer for what is due next. It is called
// with the group locked, on every change and at the start of every request.
func (c *Coordinator) look(ctx context.Context, g *group, now time.Time) {
	if c.isClosed() {
		return
	}
	// An empty group that has held no position for long enough is
	// forgotten, so that groups a client made and abandoned do not pile
	// up for the life of the broker. It is done before anything else is
	// looked at: there is nothing left in the group to settle.
	if c.expired(ctx, g, now) {
		return
	}
	outcome := g.st.settle(now)
	if outcome.failed != nil {
		g.joinErr = outcome.failed
	}
	if outcome.changed || g.dirty {
		if err := c.save(ctx, g); err != nil {
			// The state stays as it is in memory. The next look
			// writes it, if the next write goes through.
			g.dirty = true
			if !stderrors.Is(err, context.Canceled) && !stderrors.Is(err, context.DeadlineExceeded) {
				c.log.Warn("could not write the state of a consumer group", "group", g.name, "err", err)
			}
		}
	}
	g.release()
	c.arm(g, now)
}

// expired forgets a group that has been empty for longer than the config
// keeps one, and has no committed position to keep it for. It reports
// whether the group is gone. It is called with the group locked.
//
// A group with positions is kept: forgetting it would forget the positions,
// which a reader that comes back for them expects to find.
func (c *Coordinator) expired(ctx context.Context, g *group, now time.Time) bool {
	if c.cfg.EmptyGroupTTL < 0 || g.st.State != Empty || g.st.EmptySince.IsZero() {
		return false
	}
	if now.Before(g.st.EmptySince.Add(c.cfg.EmptyGroupTTL)) {
		return false
	}
	// A group that committed something is worth keeping, even empty: the
	// positions are what a reader resumes from.
	committed, err := c.offsets.FetchOffsets(ctx, g.name, nil)
	if err != nil || len(committed) > 0 {
		return false
	}
	if err := c.groups.DeleteGroup(ctx, g.name); err != nil {
		// The group stays in memory and is tried again: a backend that
		// cannot be written to now may well be later.
		c.log.Warn("could not forget an empty consumer group", "group", g.name, "err", err)
		return false
	}
	if g.timer != nil {
		g.timer.Stop()
		g.timer = nil
	}
	// The group is taken out of the map here rather than by evict, which
	// would lock a group that is locked already.
	c.mu.Lock()
	if c.byName[g.name] == g {
		delete(c.byName, g.name)
	}
	c.mu.Unlock()
	c.log.Debug("forgot an empty consumer group", "group", g.name)
	return true
}

// arm sets the group's timer for the next thing due in it, if one is due.
// It is called with the group locked.
func (c *Coordinator) arm(g *group, now time.Time) {
	if g.timer != nil {
		g.timer.Stop()
		g.timer = nil
	}
	if when, ok := g.st.nextDeadline(now, c.cfg.EmptyGroupTTL); ok {
		g.timer = time.AfterFunc(when.Sub(now), func() { c.tick(g) })
	}
}

// tick looks at the group for its timer.
func (c *Coordinator) tick(g *group) {
	ctx, cancel := context.WithTimeout(context.Background(), tickTimeout)
	defer cancel()
	g.mu.Lock()
	defer g.mu.Unlock()
	// A timer that was in flight when Close stopped it finds the
	// coordinator done, and writes nothing to a backend being closed.
	select {
	case <-c.done:
		return
	default:
	}
	c.look(ctx, g, time.Now())
}

// waiter is a request held until other members have done their part: a join
// waiting for the group to have gathered everyone, or a sync waiting for the
// leader's assignments.
type waiter struct {
	// member is the id of the member the request is for.
	member string
	// syncing says the request is a sync, and not a join.
	syncing bool
	// join and sync are the request's answer, in the one it is for. An
	// answer is written before the waiter is released, never after.
	join JoinResult
	sync SyncResult
	done chan struct{}
}

// hold keeps a request waiting until the group releases it or the context
// ends. It is called with the group locked, and returns with it locked
// again, the waiter's answer in the waiter.
func (c *Coordinator) hold(ctx context.Context, g *group, w *waiter) {
	w.done = make(chan struct{})
	g.waiters[w] = struct{}{}
	g.mu.Unlock()

	select {
	case <-w.done:
	case <-ctx.Done():
		g.mu.Lock()
		// A released request is answered even if the context ended
		// at the same moment.
		if _, waiting := g.waiters[w]; waiting {
			delete(g.waiters, w)
			w.answer(ctx.Err())
		}
		return
	case <-c.done:
		g.mu.Lock()
		if _, waiting := g.waiters[w]; waiting {
			delete(g.waiters, w)
			w.answer(store.ErrClosed())
		}
		return
	}
	g.mu.Lock()
}

// answer sets the waiter's answer to its error.
func (w *waiter) answer(err error) {
	if w.syncing {
		w.sync = SyncResult{Err: err}
		return
	}
	w.join = JoinResult{Err: err}
}

// release answers every request the group now can. It is called with the
// group locked.
func (g *group) release() {
	for w := range g.waiters {
		m := g.st.member(w.member)
		switch {
		case m == nil:
			// The member left while it waited. A join phase that
			// failed for want of a common protocol says so.
			err := g.joinErr
			if err == nil || w.syncing {
				err = errors.New(errors.UnknownMember, "member %q is no longer of the group", w.member)
			}
			w.answer(err)
		case !w.syncing && g.st.State != PreparingRebalance && g.st.State != Empty:
			// The join phase the member took part in is over.
			w.join = g.joinResult(m)
		case w.syncing && g.st.State == Stable:
			w.sync = g.syncResult(m)
		case w.syncing && g.st.State == PreparingRebalance:
			// The group is gathering again. The member has to
			// rejoin before it can sync.
			w.answer(errors.Bare(errors.RebalanceInProgress))
		default:
			// Nothing has changed for this request.
			continue
		}
		g.finish(w)
	}
	g.joinErr = nil
}

// finish releases a waiter. Its answer is set by the time this is called.
func (g *group) finish(w *waiter) {
	close(w.done)
	delete(g.waiters, w)
}

// joinResult is a member's answer to a join it took part in.
func (g *group) joinResult(m *member) JoinResult {
	r := JoinResult{
		MemberID:     m.ID,
		Generation:   g.st.Generation,
		ProtocolType: g.st.ProtocolType,
		ProtocolName: g.st.ProtocolName,
		Leader:       g.st.Leader,
	}
	// The leader is given everyone's subscription, to assign by. The
	// others are given nothing until they sync.
	if m.ID == g.st.Leader {
		r.Members = g.st.subscriptions()
	}
	return r
}

// syncResult is a member's answer to a sync in the stable group.
func (g *group) syncResult(m *member) SyncResult {
	return SyncResult{
		Generation:   g.st.Generation,
		ProtocolType: g.st.ProtocolType,
		ProtocolName: g.st.ProtocolName,
		Assignment:   m.Assignment,
	}
}

// newMemberID makes an id for a member that has none. It is what the member
// called itself, and a random suffix to tell it from every other.
func newMemberID(clientID string) string {
	var suffix [8]byte
	_, _ = rand.Read(suffix[:]) // crypto/rand.Read cannot fail
	return clientID + "-" + hex.EncodeToString(suffix[:])
}
