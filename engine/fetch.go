package engine

import (
	"context"
	"io"
	"math"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// FetchPartition is what to read from a partition.
type FetchPartition struct {
	// Partition is the partition's number.
	Partition int32
	// Offset is the offset to read from. The read starts with the batch
	// that holds the offset, which comes back whole, so that a reader
	// drops the records below the offset itself. The offset must be in
	// the partition's log, its end included: at the end, the read waits
	// for records to arrive.
	Offset int64
	// MaxBytes bounds the encoded size of what the partition returns.
	// The first batch comes back however large it is, so that a reader
	// always makes progress.
	MaxBytes int32
}

// FetchStream is what to read from the partitions of a stream.
type FetchStream struct {
	// Name is the stream's name.
	Name string
	// Partitions are the partitions to read from.
	Partitions []FetchPartition
}

// FetchRequest is what to read.
type FetchRequest struct {
	// MaxWait is how long the read may wait for records to arrive before
	// it returns what there is. The engine caps it at its MaxFetchWait.
	MaxWait time.Duration
	// MinBytes is how much the read waits for. Once the partitions have
	// this much between them, the read returns; before that it waits, up
	// to MaxWait. Zero waits for the first record.
	MinBytes int32
	// MaxBytes bounds what the whole read returns, the engine's own bound
	// at most. The first batch comes back however much it holds, so that a
	// reader always makes progress; every batch after it, of its partition
	// or of another, only while it fits in what is left. Zero leaves the
	// bound to the engine.
	MaxBytes int32
	// Streams are the streams to read from.
	Streams []FetchStream
}

// Fetched is a read's answer: where every partition asked for is in its log,
// and the records it is to give, which are read from the log as they are given
// out, a window at a time, and not all at once. What a partition still has to
// give is kept where it is, out of retention's way, until Close.
type Fetched struct {
	// Streams are what was read, in the order it was asked for.
	Streams []FetchedStream
	// engine is whose log the records are read from as they are given.
	engine *Engine
	// holds are where there are records still to give, one a partition.
	holds []fetchHold
}

// Close lets go of what the read kept. The records a partition had left to
// give are no longer kept where they are: a reader that goes on after Close
// may find them gone, and fails.
func (f *Fetched) Close() {
	holds := f.holds
	f.holds = nil
	for _, hold := range holds {
		f.engine.fetches.letGo(hold)
	}
}

// FetchedPartition is what was read from a partition.
type FetchedPartition struct {
	// Partition is the partition's number.
	Partition int32
	// Err is why the partition could not be read, such as that the offset
	// is outside its log.
	Err error
	// Bytes is the encoded size of the records the partition gives, which
	// Batches gives in offset order. It is zero when the partition gives
	// none: there was nothing at the offset, or no room left for it.
	Bytes int
	// LogStartOffset is the partition's lowest offset still in its log,
	// and LogEndOffset the offset the partition's next record will take,
	// which is how far the reader can be before it has everything. A
	// partition that could not be read has them too when it exists, and
	// -1 when the engine cannot say: when it is not there.
	LogStartOffset int64
	LogEndOffset   int64
	// LastStableOffset is the offset before which no record is in doubt,
	// which a reader that wants only committed records reads up to.
	// Streams have no records in doubt, so it is the log end offset.
	LastStableOffset int64
	// plan is where in the log the records to give are, when there are any.
	plan *fetchPlan
}

// Batches returns a reader over the records the partition gives, in offset
// order, or nil where it gives none. The reader has the records from the log
// a window at a time as they are asked for, so that it holds a window's at
// most. It is to be read before the Fetched's Close.
//
// The context the reader is given is its own, and is to be one that has not
// ended: a fetch returns when its context ends, with what it had worked out
// to give, which is read from the log as every answer is.
func (p *FetchedPartition) Batches() *BatchReader {
	if p.plan == nil {
		return nil
	}
	return &BatchReader{plan: p.plan, offset: p.plan.from}
}

// FetchedStream is what was read from a stream.
type FetchedStream struct {
	// Name is the stream's name.
	Name string
	// Partitions are what was read, in the order the partitions were
	// asked for.
	Partitions []FetchedPartition
}

// fetchWindow is how much of a partition's records is had from the log at a
// time as a read gives them out. It is a variable so that a test can shrink
// the window and exercise the seams between the windows.
var fetchWindow = 1 << 20

// fetchPlan is what one partition is to give: the batches from the one that
// holds from, up to the one before to, which is another read's.
type fetchPlan struct {
	engine   *Engine
	ref      domain.PartitionRef
	from, to int64
	// bytes is what the batches of the plan add up to, as they were when
	// the plan was made.
	bytes int
}

// BatchReader gives the batches of a fetch plan in offset order, having each
// window of them from the log as it comes to it.
type BatchReader struct {
	plan *fetchPlan
	// offset is where the next window is had from: always the start of a
	// batch, but for the first, which the read starts inside.
	offset int64
	// batches are those had and not given yet, and given how many bytes
	// were given so far.
	batches []*record.Batch
	given   int
}

// Next returns the next batch of the plan, and io.EOF once they are all
// given. It fails with errors.OffsetOutOfRange where the log no longer
// reaches the plan, as after a deletion, and with errors.Conflict where the
// log is not as the plan was made of it.
func (r *BatchReader) Next(ctx context.Context) (*record.Batch, error) {
	if len(r.batches) == 0 {
		if err := r.load(ctx); err != nil {
			return nil, err
		}
	}
	b := r.batches[0]
	r.batches = r.batches[1:]
	r.offset, r.given = b.LastOffset()+1, r.given+b.Size()
	return b, nil
}

// NextWindow returns the next window of the plan's batches, which together
// are a window of the log at the most, and io.EOF once they are all given. A
// caller that makes something else of the records has them of a window at a
// time, as one that gives the batches as they are has them one at a time. It
// fails as Next does.
func (r *BatchReader) NextWindow(ctx context.Context) ([]*record.Batch, error) {
	if len(r.batches) == 0 {
		if err := r.load(ctx); err != nil {
			return nil, err
		}
	}
	window := r.batches
	r.batches = nil
	r.offset = window[len(window)-1].LastOffset() + 1
	for _, b := range window {
		r.given += b.Size()
	}
	return window, nil
}

// load has the next window of the plan from the log, unless the one in hand
// still has batches to give, and ends with io.EOF once the plan is given.
func (r *BatchReader) load(ctx context.Context) error {
	if len(r.batches) > 0 {
		return nil
	}
	if r.offset >= r.plan.to {
		if r.given != r.plan.bytes {
			return errLogChanged(r.plan)
		}
		return io.EOF
	}
	// The last window is read for what is left of the plan and no more:
	// what the plan has to give is known to the byte.
	data, err := r.plan.engine.store.Read(ctx, r.plan.ref, r.offset, domain.ReadLimit{MaxBytes: min(fetchWindow, r.plan.bytes-r.given), MinOneBatch: true})
	if err != nil {
		return err
	}
	// A window may reach past the plan: what lies at its end or after is
	// not this read's to give.
	r.batches = data.Batches
	for i, b := range data.Batches {
		if b.BaseOffset() >= r.plan.to {
			r.batches = data.Batches[:i]
			break
		}
	}
	if len(r.batches) == 0 {
		return errLogChanged(r.plan)
	}
	return nil
}

// ReadAll returns every batch of the plan, for a caller that takes the whole
// of it in hand anyway.
func (r *BatchReader) ReadAll(ctx context.Context) ([]*record.Batch, error) {
	var out []*record.Batch
	for {
		b, err := r.Next(ctx)
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, b)
	}
}

// errLogChanged reports a partition's log that is not as a read planned it.
func errLogChanged(plan *fetchPlan) error {
	return errors.New(errors.Conflict, "the log of %s/%d is not as a read planned it", plan.ref.Stream, plan.ref.Partition)
}

// Fetch reads every partition asked for and returns what there is, waiting
// for records to arrive when there are not enough of them yet.
//
// The read returns as soon as the partitions hold MinBytes between them, or
// a partition cannot be read, or MaxWait has passed. A read that asks for no
// wait is one look. When the context ends, the read returns what it has.
//
// The records the answer has to give are read from the log as they are given
// out, and are kept where they are until the answer is closed.
func (e *Engine) Fetch(ctx context.Context, req FetchRequest) *Fetched {
	out := &Fetched{engine: e, Streams: make([]FetchedStream, len(req.Streams))}
	var refs []domain.PartitionRef
	for i, s := range req.Streams {
		out.Streams[i] = FetchedStream{Name: s.Name, Partitions: make([]FetchedPartition, len(s.Partitions))}
		for j, p := range s.Partitions {
			out.Streams[i].Partitions[j] = FetchedPartition{Partition: p.Partition}
			refs = append(refs, domain.PartitionRef{Stream: s.Name, Partition: p.Partition})
		}
	}
	// A read with nothing to read is one look, not a wait for a wake that
	// no partition can give.
	if len(refs) == 0 {
		return out
	}
	if e.isClosed() {
		return out
	}
	// No bound of its own, or a negative one, leaves the read to the
	// engine's.
	budget := req.MaxBytes
	if budget <= 0 {
		budget = int32(e.cfg.MaxFetchBytes)
	}
	budget = min(budget, int32(min(e.cfg.MaxFetchBytes, math.MaxInt32)))
	deadline := time.Now().Add(min(max(req.MaxWait, 0), e.cfg.MaxFetchWait))
	// What a round subscribed to is given up when the round is done with
	// it, so that a partition nobody reads holds no subscription.
	var release []func()
	defer func() {
		for _, give := range release {
			give()
		}
	}()
	for {
		// Subscribing comes before reading, so that records appended
		// between the read and the wait are still seen by the wait.
		for _, give := range release {
			give()
		}
		release = release[:0]
		waits := make([]<-chan struct{}, len(refs))
		for i, ref := range refs {
			ch, give := e.notify.wait(ref)
			waits[i] = ch
			release = append(release, give)
		}
		// What a round planned to give is kept where it is while the read
		// may go on to another round, which plans again, and from then on
		// until the answer is closed.
		var keeps []fetchHold
		done := e.fetchRound(ctx, req, out.Streams, budget, &keeps) || !time.Now().Before(deadline)
		if !done {
			waitFor(ctx, waits, deadline, e.done)
			done = ctx.Err() != nil || e.isClosed()
		}
		if done {
			return out.kept(keeps)
		}
		for _, hold := range keeps {
			e.fetches.letGo(hold)
		}
	}
}

// kept gives the answer holds to let go of at its Close, and returns it.
func (f *Fetched) kept(holds []fetchHold) *Fetched {
	if len(holds) > 0 {
		// An answer dropped without being closed is not to keep a log
		// from being trimmed for good.
		f.holds = holds
		runtime.AddCleanup(f, fetchKeeps.release, fetchKeeps{engine: f.engine, holds: holds})
	}
	return f
}

// fetchKeeps is the holds of an answer, let go of when an answer dropped
// without being closed is collected.
type fetchKeeps struct {
	engine *Engine
	holds  []fetchHold
}

// release lets go of the holds.
func (k fetchKeeps) release() {
	for _, hold := range k.holds {
		k.engine.fetches.letGo(hold)
	}
}

// isClosed says whether Close has been called.
func (e *Engine) isClosed() bool {
	select {
	case <-e.done:
		return true
	default:
		return false
	}
}

// maxParallelReads bounds how many partitions one fetch round reads at once,
// so that a request for many partitions does not become a request for many
// goroutines.
const maxParallelReads = 8

// extentWindow is how many batches a fetch round looks at at a time to work
// out what to read. It is a variable so that a test can shrink the window and
// exercise the seams between them.
var extentWindow = 4096

// fetchJob is one partition a round reads, and where its answer goes.
type fetchJob struct {
	i, j   int
	ref    domain.PartitionRef
	offset int64
	// maxBytes is what the partition asks for on its own. Nothing asks for
	// the first batch alone.
	maxBytes int
}

// fetchOutcome is what a round found for one job.
type fetchOutcome struct {
	// extents is the first window of the partition's batches from the
	// offset, had before what to read is worked out, and let go once it is.
	extents []domain.BatchExtent
	err     error
}

// fetchRound works out what every partition gives into out, and reports
// whether the read is done: a partition could not be read, or the partitions
// hold as much as the read waits for. What a partition is to give is appended
// to keeps, which keeps it where it is until the read is done with it.
func (e *Engine) fetchRound(ctx context.Context, req FetchRequest, out []FetchedStream, budget int32, keeps *[]fetchHold) bool {
	var jobs []fetchJob
	refs := make([]domain.PartitionRef, 0, len(req.Streams))
	for i, s := range req.Streams {
		for j, p := range s.Partitions {
			jobs = append(jobs, fetchJob{
				i: i, j: j,
				ref:      domain.PartitionRef{Stream: s.Name, Partition: p.Partition},
				offset:   p.Offset,
				maxBytes: int(max(p.MaxBytes, 0)),
			})
			refs = append(refs, domain.PartitionRef{Stream: s.Name, Partition: p.Partition})
		}
	}
	// Where every partition's log is, in one look. A partition whose offset
	// is at the end of its log has nothing to read, and its watermarks are
	// its whole answer; one that is not there has its error.
	marks, err := e.store.WatermarksMany(ctx, refs)
	if err != nil {
		for _, job := range jobs {
			out[job.i].Partitions[job.j] = FetchedPartition{Partition: job.ref.Partition, Err: err, LogStartOffset: -1, LogEndOffset: -1, LastStableOffset: -1}
		}
		return true
	}
	// What there is to give is kept where it is from before it is planned
	// until it has been given, so that the log does not change under the
	// plan: retention would truncate it, compaction rewrite it. The batch
	// the offset is in is kept whole, from where it starts.
	//
	// The partition's log is held for reading from before the hold is
	// registered until what it gives has been worked out. A rewrite takes
	// the same lock for writing around where the lowest hold is and the
	// work that follows: a hold registered before it is seen, and one
	// registered while a window is being rewritten waits for it, then plans
	// over the log as that window left it.
	// held says of each job whether its records are kept where they are.
	held := make([]bool, len(jobs))
	// A partition named more than once in the read takes its lock once: a
	// read lock taken twice by one goroutine deadlocks behind a writer that
	// is waiting for the first. The lock is let go when the last job that
	// needs it has planned.
	type planning struct {
		release func()
		left    int
	}
	locks := make(map[domain.PartitionRef]*planning)
	plans := make([]*planning, len(jobs))
	letPlanGo := func(k int) {
		p := plans[k]
		if p == nil {
			return
		}
		plans[k] = nil
		p.left--
		if p.left == 0 {
			p.release()
		}
	}
	defer func() {
		for k := range plans {
			letPlanGo(k)
		}
	}()
	letGo := func(k int) {
		if held[k] {
			e.fetches.letGo(fetchHold{jobs[k].ref, jobs[k].offset})
			held[k] = false
		}
	}
	for k, job := range jobs {
		if mark := marks[k]; mark.Err == nil && job.offset != mark.Watermarks.LogEndOffset {
			p := locks[job.ref]
			if p == nil {
				p = &planning{release: e.logLocks.read(job.ref)}
				locks[job.ref] = p
			}
			p.left++
			plans[k] = p
			e.fetches.hold(fetchHold{job.ref, job.offset})
			held[k] = true
		}
	}

	// What is given is worked out first, from where each batch reaches and
	// how large it is, which reads no record: a partition is read for the
	// batches the round gives back and no more. Reading first and leaving
	// out what did not fit afterwards read many times what a read returned,
	// and held it all at once.
	//
	// The first window of each partition's batches is had in parallel, and
	// what each gives back is then worked out in the order the read gives
	// it back, which asks for a further window only where it is needed.
	outcomes := make([]fetchOutcome, len(jobs))
	var loading sync.WaitGroup
	looking := make(chan struct{}, maxParallelReads)
	for k, job := range jobs {
		mark := marks[k]
		if mark.Err != nil || job.offset == mark.Watermarks.LogEndOffset {
			continue
		}
		loading.Add(1)
		looking <- struct{}{}
		go func(k int, job fetchJob) {
			defer loading.Done()
			defer func() { <-looking }()
			outcomes[k].extents, outcomes[k].err = e.store.Extents(ctx, job.ref, job.offset, extentWindow)
		}(k, job)
	}
	loading.Wait()

	total, served, failed := 0, false, false
	for k, job := range jobs {
		outcome, mark := &outcomes[k], marks[k]
		fp := &out[job.i].Partitions[job.j]
		// A partition that gives back nothing has its watermarks for
		// its whole answer.
		place := FetchedPartition{Partition: job.ref.Partition, LogStartOffset: mark.Watermarks.LogStartOffset, LogEndOffset: mark.Watermarks.LogEndOffset, LastStableOffset: mark.Watermarks.LogEndOffset}
		size, end := 0, int64(0)
		var planErr error
		switch {
		case mark.Err != nil:
			place = FetchedPartition{Partition: job.ref.Partition, Err: mark.Err, LogStartOffset: -1, LogEndOffset: -1, LastStableOffset: -1}
			failed = true
		case job.offset == mark.Watermarks.LogEndOffset:
		case outcome.err != nil:
			planErr = outcome.err
		default:
			size, end, planErr = e.planRead(ctx, job, outcome.extents, int(budget), total, served)
		}
		// What the partition gives is worked out: a rewrite may go on now
		// without changing the plan, as the hold keeps the records the
		// plan names where they are.
		letPlanGo(k)
		outcome.extents = nil
		if planErr != nil {
			// The log could not be told of, or the offset is outside
			// it. The partition still says where it is.
			place = FetchedPartition{Partition: job.ref.Partition, Err: planErr, LogStartOffset: mark.Watermarks.LogStartOffset, LogEndOffset: mark.Watermarks.LogEndOffset, LastStableOffset: mark.Watermarks.LogEndOffset}
			failed = true
		}
		*fp = place
		if size == 0 {
			letGo(k)
			continue
		}
		place.Bytes, place.plan = size, &fetchPlan{engine: e, ref: job.ref, from: job.offset, to: end, bytes: size}
		*fp = place
		total += size
		served = true
		*keeps = append(*keeps, fetchHold{job.ref, job.offset})
		held[k] = false
	}
	// A read with nothing yet waits for records, whatever little it asks
	// for: the round is done only once there is something, and as much of
	// it as the read wants.
	return failed || total > 0 && total >= int(max(req.MinBytes, 0))
}

// planRead works out what a round gives of one partition: the bytes of the
// batches it gives back, in the order it gives them, and where they end. A
// partition's first batch comes back however large it is, and one after it
// while it fits in what the partition asks for; once the read has given back
// a batch, of this partition or another, a batch comes back only while it
// fits in what is left of the budget. total is what the partitions before
// were worked out to give back, and served whether any was. first is the
// window of the partition's batches from the offset, had already; another is
// read only where the first is not enough to tell. The end is where the batch
// after the last one given starts, which is where another read is to start.
func (e *Engine) planRead(ctx context.Context, job fetchJob, first []domain.BatchExtent, budget, total int, served bool) (int, int64, error) {
	size := 0
	extents, offset := first, job.offset
	for {
		for _, x := range extents {
			// The first batch of the partition comes back however large
			// it is; another while the partition has room for it.
			fitsPartition := size == 0 || size < job.maxBytes && size+x.Size <= job.maxBytes
			// The first batch of the read comes back however large it
			// is; another while the budget has room for it.
			fitsBudget := !served || total+x.Size <= budget
			if !fitsPartition || !fitsBudget {
				return size, offset, nil
			}
			size, total, served = size+x.Size, total+x.Size, true
			offset = x.Last + 1
			if size >= job.maxBytes {
				return size, offset, nil
			}
		}
		// A window that is not full came to the end of the log.
		if len(extents) < extentWindow {
			return size, offset, nil
		}
		var err error
		if extents, err = e.store.Extents(ctx, job.ref, offset, extentWindow); err != nil {
			return 0, 0, err
		}
	}
}

// fetchHold is where a read still has records to give in a partition: from
// the offset it asked for. What it has to give is kept where it is until the
// hold is let go of.
type fetchHold struct {
	ref    domain.PartitionRef
	offset int64
}

// fetchHolds is where reads still have records to give in each partition. A
// log is truncated no further than the batch the lowest hold of it is in, and
// compacted no further, so that what a read worked out to give is there to be
// given, as it was worked out.
type fetchHolds struct {
	mu sync.Mutex
	at map[domain.PartitionRef][]int64
}

// hold keeps a partition's records from the offset on where they are, until
// the hold is let go of.
func (h *fetchHolds) hold(hold fetchHold) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.at == nil {
		h.at = make(map[domain.PartitionRef][]int64)
	}
	h.at[hold.ref] = append(h.at[hold.ref], hold.offset)
}

// letGo gives up a hold. One let go of already has nothing left to let go of.
func (h *fetchHolds) letGo(hold fetchHold) {
	h.mu.Lock()
	defer h.mu.Unlock()
	at := h.at[hold.ref]
	if i := slices.Index(at, hold.offset); i >= 0 {
		h.at[hold.ref] = slices.Delete(at, i, i+1)
	}
	if len(h.at[hold.ref]) == 0 {
		delete(h.at, hold.ref)
	}
}

// count is how many holds there are, over every partition.
func (h *fetchHolds) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, at := range h.at {
		n += len(at)
	}
	return n
}

// lowest is the lowest offset held in the partition, and whether any is.
func (h *fetchHolds) lowest(ref domain.PartitionRef) (int64, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.at[ref]) == 0 {
		return 0, false
	}
	return slices.Min(h.at[ref]), true
}

// waitFor blocks until one of the channels closes, the deadline passes, the
// context ends, or the engine is closed.
func waitFor(ctx context.Context, waits []<-chan struct{}, deadline time.Time, done <-chan struct{}) {
	cases := make([]reflect.SelectCase, 0, len(waits)+3)
	for _, ch := range waits {
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)})
	}
	if done != nil {
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(done)})
	}
	if ctx.Done() != nil {
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())})
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(timer.C)})
	reflect.Select(cases)
}
