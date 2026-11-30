// Package mem is the in-memory storage backend.
//
// It keeps everything in the process's memory and loses it when the process
// ends. The broker uses it when it is configured with a memory:// URL, which
// suits a test that needs a broker for a moment.
//
// It is also the reference implementation of the storage port. It is the
// smallest backend, and every rule the port states is spelled out here once,
// so the tests in store/storetest run against it first and every other
// backend is held to what it does.
package mem

import (
	"bytes"
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

// Scheme is the URL scheme the backend serves.
const Scheme = "memory"

// Factory opens the backend, as store.Registry wants.
func Factory(_ context.Context, opt store.Options) (store.Store, error) {
	if opt.URL.RawQuery != "" {
		return nil, errors.New(errors.InvalidArgument, "the memory backend takes no options, and the URL has %q", opt.URL.RawQuery)
	}
	return New(), nil
}

// Backend is the in-memory store. It is safe for concurrent use.
type Backend struct {
	mu             sync.RWMutex
	streams        map[string]*stream
	byID           map[domain.ID]*stream
	groups         map[string]store.GroupRecord
	offsets        map[string]map[domain.PartitionRef]store.CommittedOffset
	principals     map[string]store.PrincipalCredential
	meta           map[string]string
	nextProducerID int64
	closed         bool
}

// stream is a stream with its configuration and partitions.
type stream struct {
	info   domain.Stream
	config map[string]string
	parts  []*partition
}

// partition is a partition's log.
type partition struct {
	// batches are in offset order and do not overlap.
	batches []*record.Batch
	start   int64
	end     int64
	size    int64
	// producers holds the idempotent producer state by producer id.
	producers map[int64]*domain.ProducerState
}

// New returns an empty backend.
func New() *Backend {
	return &Backend{
		streams:        map[string]*stream{},
		byID:           map[domain.ID]*stream{},
		groups:         map[string]store.GroupRecord{},
		offsets:        map[string]map[domain.PartitionRef]store.CommittedOffset{},
		principals:     map[string]store.PrincipalCredential{},
		meta:           map[string]string{},
		nextProducerID: 1,
	}
}

// Ping reports whether the backend is open.
func (b *Backend) Ping(context.Context) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.open()
}

// Location says that the data is in memory, on no disk there is room to
// tell of.
func (b *Backend) Location() store.Location {
	return store.Location{Dir: ":memory:", TotalBytes: -1, UsableBytes: -1}
}

// Close closes the backend. Its data stays until the last reference to it
// goes, but the backend refuses every call.
func (b *Backend) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

// open reports whether the backend is open. It is called under the lock.
func (b *Backend) open() error {
	if b.closed {
		return store.ErrClosed()
	}
	return nil
}

// partition returns the partition ref names. It is called under the lock.
func (b *Backend) partition(ref domain.PartitionRef) (*partition, error) {
	s, ok := b.streams[ref.Stream]
	if !ok {
		return nil, errors.New(errors.UnknownStream, "stream %q", ref.Stream)
	}
	if ref.Partition < 0 || ref.Partition >= s.info.Partitions {
		return nil, errors.New(errors.UnknownPartition, "partition %d of stream %q", ref.Partition, ref.Stream)
	}
	return s.parts[ref.Partition], nil
}

func (p *partition) watermarks() domain.Watermarks {
	return domain.Watermarks{LogStartOffset: p.start, LogEndOffset: p.end, SizeBytes: p.size}
}

// Streams.

// CreateStream creates a stream.
func (b *Backend) CreateStream(_ context.Context, ns domain.NewStream) (domain.Stream, error) {
	if ns.Partitions <= 0 {
		return domain.Stream{}, errors.New(errors.InvalidPartitionCount, "%d partitions", ns.Partitions)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return domain.Stream{}, err
	}
	if _, exists := b.streams[ns.Name]; exists {
		return domain.Stream{}, errors.New(errors.StreamExists, "stream %q", ns.Name)
	}
	s := &stream{
		info: domain.Stream{
			ID:         domain.NewID(),
			Name:       ns.Name,
			Partitions: ns.Partitions,
			CreatedAt:  time.Now().UTC(),
		},
		config: maps.Clone(ns.Config),
	}
	for range ns.Partitions {
		s.parts = append(s.parts, &partition{producers: map[int64]*domain.ProducerState{}})
	}
	b.streams[ns.Name] = s
	b.byID[s.info.ID] = s
	return s.info, nil
}

// DeleteStream removes a stream and every position committed to it.
func (b *Backend) DeleteStream(_ context.Context, name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return err
	}
	s, ok := b.streams[name]
	if !ok {
		return errors.New(errors.UnknownStream, "stream %q", name)
	}
	delete(b.streams, name)
	delete(b.byID, s.info.ID)
	for _, committed := range b.offsets {
		for ref := range committed {
			if ref.Stream == name {
				delete(committed, ref)
			}
		}
	}
	return nil
}

// GetStream returns a stream.
func (b *Backend) GetStream(_ context.Context, name string) (domain.Stream, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return domain.Stream{}, err
	}
	s, ok := b.streams[name]
	if !ok {
		return domain.Stream{}, errors.New(errors.UnknownStream, "stream %q", name)
	}
	return s.info, nil
}

// GetStreamByID returns the stream with an ID.
func (b *Backend) GetStreamByID(_ context.Context, id domain.ID) (domain.Stream, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return domain.Stream{}, err
	}
	s, ok := b.byID[id]
	if !ok {
		return domain.Stream{}, errors.New(errors.UnknownStream, "stream with id %s", id)
	}
	return s.info, nil
}

// ListStreams lists streams.
func (b *Backend) ListStreams(_ context.Context, names []string) ([]domain.Stream, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	if names == nil {
		out := make([]domain.Stream, 0, len(b.streams))
		for _, s := range b.streams {
			out = append(out, s.info)
		}
		slices.SortFunc(out, func(a, c domain.Stream) int { return strings.Compare(a.Name, c.Name) })
		return out, nil
	}
	// A name asked for twice is answered once.
	out := make([]domain.Stream, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		if s, ok := b.streams[name]; ok {
			out = append(out, s.info)
		}
	}
	return out, nil
}

// GetStreamConfig returns a stream's configuration.
func (b *Backend) GetStreamConfig(_ context.Context, name string) (map[string]string, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	s, ok := b.streams[name]
	if !ok {
		return nil, errors.New(errors.UnknownStream, "stream %q", name)
	}
	return maps.Clone(s.config), nil
}

// AlterStreamConfig applies changes to a stream's configuration.
func (b *Backend) AlterStreamConfig(_ context.Context, name string, ops []domain.ConfigOp) (map[string]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	s, ok := b.streams[name]
	if !ok {
		return nil, errors.New(errors.UnknownStream, "stream %q", name)
	}
	if s.config == nil {
		s.config = map[string]string{}
	}
	for _, op := range ops {
		switch op.Op {
		case domain.ConfigSet:
			s.config[op.Name] = op.Value
		case domain.ConfigDelete:
			delete(s.config, op.Name)
		}
	}
	return maps.Clone(s.config), nil
}

// Log.

// Append appends batches to a partition.
func (b *Backend) Append(_ context.Context, ref domain.PartitionRef, batches []*record.Batch) (domain.AppendResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return domain.AppendResult{}, err
	}
	p, err := b.partition(ref)
	if err != nil {
		return domain.AppendResult{}, err
	}
	// The producers' states are checked on copies, so that nothing changes
	// unless every batch passes.
	check, err := domain.CheckAppend(p.end, batches, func(producerID int64) (*domain.ProducerState, error) {
		if state, ok := p.producers[producerID]; ok {
			return state.Clone(), nil
		}
		return domain.NewProducerState(), nil
	})
	if err != nil {
		return domain.AppendResult{}, err
	}
	if check.Duplicate != nil {
		return check.Result(p.start), nil
	}
	// The batches are kept past the call, so they are the backend's own:
	// what the caller does with the bytes they were parsed from is not
	// its affair.
	for _, batch := range check.Stored {
		p.batches = append(p.batches, batch.Clone())
		p.size += int64(batch.Size())
	}
	p.end = check.Next
	for producerID, state := range check.States {
		p.producers[producerID] = state
	}
	return check.Result(p.start), nil
}

// Read returns whole batches from a partition.
func (b *Backend) Read(_ context.Context, ref domain.PartitionRef, offset int64, limit domain.ReadLimit) (domain.PartitionData, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return domain.PartitionData{}, err
	}
	p, err := b.partition(ref)
	if err != nil {
		return domain.PartitionData{}, err
	}
	if offset < p.start || offset > p.end {
		return domain.PartitionData{}, errors.New(errors.OffsetOutOfRange, "offset %d is outside [%d, %d)", offset, p.start, p.end)
	}
	// The batch that holds the offset is returned whole; a reader drops
	// the records below the offset itself.
	i := sort.Search(len(p.batches), func(i int) bool { return p.batches[i].LastOffset() >= offset })
	var out []*record.Batch
	var size int
	for ; i < len(p.batches); i++ {
		batch := p.batches[i]
		if size+batch.Size() > limit.MaxBytes && (len(out) > 0 || !limit.MinOneBatch) {
			break
		}
		out = append(out, batch)
		size += batch.Size()
		if size >= limit.MaxBytes {
			break
		}
	}
	return domain.PartitionData{Watermarks: p.watermarks(), Batches: out}, nil
}

// Watermarks returns a partition's watermarks.
func (b *Backend) Watermarks(_ context.Context, ref domain.PartitionRef) (domain.Watermarks, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return domain.Watermarks{}, err
	}
	p, err := b.partition(ref)
	if err != nil {
		return domain.Watermarks{}, err
	}
	return p.watermarks(), nil
}

// WatermarksMany returns the watermarks of each partition named.
func (b *Backend) WatermarksMany(_ context.Context, refs []domain.PartitionRef) ([]domain.PartitionWatermark, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	out := make([]domain.PartitionWatermark, len(refs))
	for i, ref := range refs {
		out[i].Ref = ref
		p, err := b.partition(ref)
		if err != nil {
			out[i].Err = err
			continue
		}
		out[i].Watermarks = p.watermarks()
	}
	return out, nil
}

// Extents returns the extents of the batches from an offset on.
func (b *Backend) Extents(_ context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	p, err := b.partition(ref)
	if err != nil {
		return nil, err
	}
	if offset < p.start || offset > p.end {
		return nil, errors.New(errors.OffsetOutOfRange, "offset %d is outside [%d, %d)", offset, p.start, p.end)
	}
	var out []domain.BatchExtent
	// The batch that holds the offset is first, as a read starts with it.
	for i := sort.Search(len(p.batches), func(i int) bool { return p.batches[i].LastOffset() >= offset }); i < len(p.batches) && len(out) < limit; i++ {
		out = append(out, extentOf(p.batches[i]))
	}
	return out, nil
}

// ExtentsBefore returns the extents of the batches that end before an
// offset, the newest first.
func (b *Backend) ExtentsBefore(_ context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	p, err := b.partition(ref)
	if err != nil {
		return nil, err
	}
	if offset < p.start || offset > p.end {
		return nil, errors.New(errors.OffsetOutOfRange, "offset %d is outside [%d, %d)", offset, p.start, p.end)
	}
	var out []domain.BatchExtent
	// The batches are taken back from the one before the offset: the one
	// that holds the offset does not end before it.
	for i := sort.Search(len(p.batches), func(i int) bool { return p.batches[i].LastOffset() >= offset }) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, extentOf(p.batches[i]))
	}
	return out, nil
}

// extentOf is where a batch reaches and how large it is.
func extentOf(batch *record.Batch) domain.BatchExtent {
	return domain.BatchExtent{First: batch.BaseOffset(), Last: batch.LastOffset(), Size: batch.Size()}
}

// OffsetForTimestamp returns the first record at or after a timestamp.
func (b *Backend) OffsetForTimestamp(_ context.Context, ref domain.PartitionRef, timestamp int64) (int64, int64, bool, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return 0, 0, false, err
	}
	p, err := b.partition(ref)
	if err != nil {
		return 0, 0, false, err
	}
	// Batches do not have to run forward in time, so they are scanned in
	// offset order for the first that can hold the record.
	for _, batch := range p.batches {
		if batch.MaxTimestamp() < timestamp {
			continue
		}
		records, err := batch.Records()
		if err != nil {
			return 0, 0, false, errors.Wrapf(err, errors.InvalidRecord, "batch at offset %d", batch.BaseOffset())
		}
		for _, r := range records {
			if r.Timestamp >= timestamp {
				return r.Offset, r.Timestamp, true, nil
			}
		}
	}
	return 0, 0, false, nil
}

// MaxTimestamp returns the first record with the latest timestamp.
func (b *Backend) MaxTimestamp(_ context.Context, ref domain.PartitionRef) (int64, int64, bool, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return 0, 0, false, err
	}
	p, err := b.partition(ref)
	if err != nil {
		return 0, 0, false, err
	}
	var latest *record.Batch
	for _, batch := range p.batches {
		if latest == nil || batch.MaxTimestamp() > latest.MaxTimestamp() {
			latest = batch
		}
	}
	if latest == nil {
		return 0, 0, false, nil
	}
	records, err := latest.Records()
	if err != nil {
		return 0, 0, false, errors.Wrapf(err, errors.InvalidRecord, "batch at offset %d", latest.BaseOffset())
	}
	for _, r := range records {
		if r.Timestamp == latest.MaxTimestamp() {
			return r.Offset, r.Timestamp, true, nil
		}
	}
	// A batch's header promises a record with its max timestamp.
	return 0, 0, false, errors.New(errors.InvalidRecord, "batch at offset %d has no record at its max timestamp %d", latest.BaseOffset(), latest.MaxTimestamp())
}

// Truncate removes the records below an offset.
func (b *Backend) Truncate(_ context.Context, ref domain.PartitionRef, newLogStart int64) (domain.Watermarks, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return domain.Watermarks{}, err
	}
	p, err := b.partition(ref)
	if err != nil {
		return domain.Watermarks{}, err
	}
	if newLogStart < 0 || newLogStart > p.end {
		return domain.Watermarks{}, errors.New(errors.OffsetOutOfRange, "log start offset %d is outside the log, which ends at %d", newLogStart, p.end)
	}
	// The batches before the cut go. The cut may fall inside the first
	// batch after it, which is then kept from where the log starts, so
	// that no batch holds a record below it.
	cut := sort.Search(len(p.batches), func(i int) bool { return p.batches[i].LastOffset() >= newLogStart })
	kept := p.batches[cut:]
	var rest *record.Batch
	if len(kept) > 0 && kept[0].BaseOffset() < newLogStart {
		if rest, err = kept[0].From(newLogStart); err != nil {
			return domain.Watermarks{}, err
		}
	}
	var removed int64
	for _, batch := range p.batches[:cut] {
		removed += int64(batch.Size())
	}
	p.batches = slices.Delete(p.batches, 0, cut)
	if rest != nil {
		removed += int64(p.batches[0].Size() - rest.Size())
		p.batches[0] = rest
	}
	p.size -= removed
	if newLogStart > p.start {
		p.start = newLogStart
	}
	return p.watermarks(), nil
}

// Replace swaps a range of batches for others.
func (b *Backend) Replace(_ context.Context, ref domain.PartitionRef, from, to int64, batches []*record.Batch) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return err
	}
	p, err := b.partition(ref)
	if err != nil {
		return err
	}
	if from < p.start || from >= to || to > p.end {
		return errors.New(errors.InvalidArgument, "range [%d, %d) is not inside the log [%d, %d)", from, to, p.start, p.end)
	}
	// A batch that straddles an end of the range cannot be swapped whole.
	for _, batch := range p.batches {
		first, last := batch.BaseOffset(), batch.LastOffset()
		if first < from && last >= from || first < to && last >= to {
			return errors.New(errors.InvalidArgument, "the batch at [%d, %d] straddles the range [%d, %d)", first, last, from, to)
		}
	}
	last := from - 1
	for _, batch := range batches {
		if batch.BaseOffset() <= last || batch.LastOffset() >= to {
			return errors.New(errors.InvalidArgument, "the batch at [%d, %d] does not fit in the range [%d, %d) after the batch that ends at %d", batch.BaseOffset(), batch.LastOffset(), from, to, last)
		}
		last = batch.LastOffset()
	}

	kept := p.batches[:0:0]
	for _, batch := range p.batches {
		if batch.LastOffset() < from || batch.BaseOffset() >= to {
			kept = append(kept, batch)
		}
	}
	for _, batch := range batches {
		// The backend keeps the batch past the call, so it is its own.
		kept = append(kept, batch.Clone())
	}
	slices.SortFunc(kept, func(a, c *record.Batch) int { return cmp.Compare(a.BaseOffset(), c.BaseOffset()) })
	p.batches = kept
	p.size = 0
	for _, batch := range p.batches {
		p.size += int64(batch.Size())
	}
	if from == p.start {
		p.start = to
		if len(batches) > 0 {
			p.start = batches[0].BaseOffset()
		}
	}
	for id, state := range p.producers {
		if from <= state.LatestOffset() && state.LatestOffset() < to {
			delete(p.producers, id)
		}
	}
	return nil
}

// ProducerStore.

// AllocateProducerID returns the next producer id.
func (b *Backend) AllocateProducerID(_ context.Context) (int64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return 0, err
	}
	if b.nextProducerID == math.MaxInt64 {
		return 0, errors.New(errors.Unavailable, "no producer id is left")
	}
	id := b.nextProducerID
	b.nextProducerID++
	return id, nil
}

// Groups.

// GetGroup returns a consumer group.
func (b *Backend) GetGroup(_ context.Context, name string) (store.GroupRecord, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return store.GroupRecord{}, err
	}
	rec, ok := b.groups[name]
	if !ok {
		return store.GroupRecord{}, errors.New(errors.UnknownGroup, "consumer group %q", name)
	}
	rec.Detail = bytes.Clone(rec.Detail)
	return rec, nil
}

// PutGroup stores a consumer group over the version it expects.
func (b *Backend) PutGroup(_ context.Context, rec store.GroupRecord, expectedVersion int64) (store.GroupRecord, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return store.GroupRecord{}, err
	}
	current, exists := b.groups[rec.Name]
	if (exists && current.Version != expectedVersion) || (!exists && expectedVersion != 0) {
		return store.GroupRecord{}, &store.ConflictError{Current: current}
	}
	rec.Detail = bytes.Clone(rec.Detail)
	if exists {
		rec.Version = current.Version + 1
	} else {
		rec.Version = 1
	}
	b.groups[rec.Name] = rec
	return rec, nil
}

// DeleteGroup removes a consumer group with its committed positions.
func (b *Backend) DeleteGroup(_ context.Context, name string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return err
	}
	if _, ok := b.groups[name]; !ok {
		return errors.New(errors.UnknownGroup, "consumer group %q", name)
	}
	delete(b.groups, name)
	delete(b.offsets, name)
	return nil
}

// ListGroups lists consumer groups.
func (b *Backend) ListGroups(_ context.Context) ([]store.GroupSummary, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	out := make([]store.GroupSummary, 0, len(b.groups))
	for _, rec := range b.groups {
		out = append(out, store.GroupSummary{Name: rec.Name, ProtocolType: rec.ProtocolType, State: rec.State})
	}
	slices.SortFunc(out, func(a, c store.GroupSummary) int { return strings.Compare(a.Name, c.Name) })
	return out, nil
}

// Offsets.

// CommitOffsets stores a group's committed positions.
func (b *Backend) CommitOffsets(_ context.Context, group string, commits []store.OffsetCommit) ([]error, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	if _, ok := b.groups[group]; !ok {
		return nil, errors.New(errors.UnknownGroup, "consumer group %q", group)
	}
	committed, ok := b.offsets[group]
	if !ok {
		committed = map[domain.PartitionRef]store.CommittedOffset{}
		b.offsets[group] = committed
	}
	now := time.Now().UTC()
	out := make([]error, len(commits))
	for i, c := range commits {
		if _, err := b.partition(c.Partition); err != nil {
			out[i] = err
			continue
		}
		committed[c.Partition] = store.CommittedOffset{
			Offset:      c.Offset,
			LeaderEpoch: c.LeaderEpoch,
			Metadata:    cloneString(c.Metadata),
			CommittedAt: now,
		}
	}
	return out, nil
}

// FetchOffsets returns a group's committed positions.
func (b *Backend) FetchOffsets(_ context.Context, group string, partitions []domain.PartitionRef) (map[domain.PartitionRef]store.CommittedOffset, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	if _, ok := b.groups[group]; !ok {
		return nil, errors.New(errors.UnknownGroup, "consumer group %q", group)
	}
	committed := b.offsets[group]
	out := make(map[domain.PartitionRef]store.CommittedOffset, len(partitions))
	if partitions == nil {
		maps.Copy(out, committed)
		return out, nil
	}
	for _, ref := range partitions {
		if c, ok := committed[ref]; ok {
			c.Metadata = cloneString(c.Metadata)
			out[ref] = c
		} else {
			out[ref] = store.Uncommitted()
		}
	}
	return out, nil
}

// Principals.

// UpsertPrincipal stores a credential.
func (b *Backend) UpsertPrincipal(_ context.Context, principal store.PrincipalCredential) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return err
	}
	principal.Credential = bytes.Clone(principal.Credential)
	b.principals[principalKey(principal.Name, principal.Mechanism)] = principal
	return nil
}

// DeletePrincipal removes a credential.
func (b *Backend) DeletePrincipal(_ context.Context, name, mechanism string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return err
	}
	key := principalKey(name, mechanism)
	if _, ok := b.principals[key]; !ok {
		return errors.New(errors.UnknownPrincipal, "user %q has no %s credential", name, mechanism)
	}
	delete(b.principals, key)
	return nil
}

// GetPrincipal returns a credential.
func (b *Backend) GetPrincipal(_ context.Context, name, mechanism string) (store.PrincipalCredential, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return store.PrincipalCredential{}, err
	}
	principal, ok := b.principals[principalKey(name, mechanism)]
	if !ok {
		return store.PrincipalCredential{}, errors.New(errors.UnknownPrincipal, "user %q has no %s credential", name, mechanism)
	}
	principal.Credential = bytes.Clone(principal.Credential)
	return principal, nil
}

// ListPrincipals returns every credential.
func (b *Backend) ListPrincipals(_ context.Context) ([]store.PrincipalCredential, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return nil, err
	}
	out := make([]store.PrincipalCredential, 0, len(b.principals))
	for _, principal := range b.principals {
		principal.Credential = bytes.Clone(principal.Credential)
		out = append(out, principal)
	}
	slices.SortFunc(out, func(a, c store.PrincipalCredential) int {
		return strings.Compare(a.Name+"/"+a.Mechanism, c.Name+"/"+c.Mechanism)
	})
	return out, nil
}

// Meta.

// MetaGet returns a setting.
func (b *Backend) MetaGet(_ context.Context, key string) (string, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := b.open(); err != nil {
		return "", err
	}
	return b.meta[key], nil
}

// MetaPut sets a setting.
func (b *Backend) MetaPut(_ context.Context, key, value string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.open(); err != nil {
		return err
	}
	b.meta[key] = value
	return nil
}

func principalKey(name, mechanism string) string {
	return name + "\x00" + mechanism
}

func cloneString(s *string) *string {
	if s == nil {
		return nil
	}
	c := *s
	return &c
}
