package engine

import (
	"context"
	"math"
	"reflect"
	"sync"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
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

// FetchedPartition is what was read from a partition.
type FetchedPartition struct {
	// Partition is the partition's number.
	Partition int32
	// Err is why the partition could not be read, such as that the offset
	// is outside its log.
	Err error
	// Batches are the records read, in offset order, or empty.
	Batches []*record.Batch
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
}

// FetchedStream is what was read from a stream.
type FetchedStream struct {
	// Name is the stream's name.
	Name string
	// Partitions are what was read, in the order the partitions were
	// asked for.
	Partitions []FetchedPartition
}

// Fetch reads every partition asked for and returns what there is, waiting
// for records to arrive when there are not enough of them yet.
//
// The read returns as soon as the partitions hold MinBytes between them, or
// a partition cannot be read, or MaxWait has passed. A read that asks for no
// wait is one look. When the context ends, the read returns what it has.
func (e *Engine) Fetch(ctx context.Context, req FetchRequest) []FetchedStream {
	out := make([]FetchedStream, len(req.Streams))
	var refs []domain.PartitionRef
	for i, s := range req.Streams {
		out[i] = FetchedStream{Name: s.Name, Partitions: make([]FetchedPartition, len(s.Partitions))}
		for j, p := range s.Partitions {
			out[i].Partitions[j] = FetchedPartition{Partition: p.Partition}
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
		if e.fetchRound(ctx, req, out, budget) || !time.Now().Before(deadline) {
			return out
		}
		if waitFor(ctx, waits, deadline, e.done); ctx.Err() != nil || e.isClosed() {
			return out
		}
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
	// bytes is what the round worked out to read of the partition, in the
	// order it comes back. Nothing is read for a job with none.
	bytes int
	data  domain.PartitionData
	err   error
	// watermarks is where a partition that could not be read is, when that
	// could be told.
	watermarks domain.Watermarks
	hasMarks   bool
}

// fetchRound reads every partition into out. It reports whether the read is
// done: a partition could not be read, or the partitions hold as much as the
// read waits for.
func (e *Engine) fetchRound(ctx context.Context, req FetchRequest, out []FetchedStream, budget int32) bool {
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

	// What is read is worked out first, from where each batch reaches and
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

	total, served := 0, false
	for k, job := range jobs {
		outcome, mark := &outcomes[k], marks[k]
		switch {
		case mark.Err != nil:
			outcome.err = mark.Err
			continue
		case job.offset == mark.Watermarks.LogEndOffset:
			continue
		}
		var size int
		var planErr error
		if outcome.err != nil {
			planErr = outcome.err
		} else {
			size, planErr = e.planRead(ctx, job, outcome.extents, int(budget), total, served)
		}
		outcome.extents = nil
		if planErr != nil {
			// The log could not be told of, or the offset is outside
			// it. The partition still says where it is.
			outcome.err, outcome.watermarks, outcome.hasMarks = planErr, mark.Watermarks, true
			continue
		}
		outcome.bytes = size
		total += size
		served = served || size > 0
	}
	// Then each partition is read for what was worked out, the first batch
	// of a partition's read included however large it is.
	var wg sync.WaitGroup
	room := make(chan struct{}, maxParallelReads)
	for k, job := range jobs {
		if outcomes[k].bytes == 0 {
			continue
		}
		wg.Add(1)
		room <- struct{}{}
		go func(k int, job fetchJob) {
			defer wg.Done()
			defer func() { <-room }()
			outcome := &outcomes[k]
			// A byte past what was worked out: the batches planned fit
			// under it, and the one after them does not.
			outcome.data, outcome.err = e.store.Read(ctx, job.ref, job.offset, domain.ReadLimit{MaxBytes: outcome.bytes + 1, MinOneBatch: true})
			if outcome.err != nil {
				w, werr := e.store.Watermarks(ctx, job.ref)
				outcome.watermarks, outcome.hasMarks = w, werr == nil
			}
		}(k, job)
	}
	wg.Wait()

	// The first batch comes back however much it holds, so that a reader
	// always makes progress. Every batch after it, of its partition or of
	// another, comes back only while it fits in what is left of the budget.
	// What was worked out gives the same, unless the log changed under it;
	// what comes back is counted again as it is given out.
	total, served = 0, false
	failed := false
	for k, job := range jobs {
		fp := &out[job.i].Partitions[job.j]
		outcome := outcomes[k]
		switch {
		case outcome.err != nil:
			// A partition that cannot be read at the offset asked
			// for still has watermarks to give when it is there:
			// they tell a reader whose offset was out of range
			// where the log is. One that is not there has none.
			*fp = FetchedPartition{Partition: job.ref.Partition, Err: outcome.err, LogStartOffset: -1, LogEndOffset: -1, LastStableOffset: -1}
			if outcome.hasMarks {
				w := outcome.watermarks
				fp.LogStartOffset, fp.LogEndOffset, fp.LastStableOffset = w.LogStartOffset, w.LogEndOffset, w.LogEndOffset
			}
			failed = true
		case outcome.bytes == 0:
			// Nothing to read, or no room left for it: the watermarks
			// are the answer.
			w := marks[k].Watermarks
			*fp = FetchedPartition{Partition: job.ref.Partition, LogStartOffset: w.LogStartOffset, LogEndOffset: w.LogEndOffset, LastStableOffset: w.LogEndOffset}
		default:
			data := outcome.data
			fp.LogStartOffset, fp.LogEndOffset, fp.LastStableOffset = data.LogStartOffset, data.LogEndOffset, data.LogEndOffset
			// What a round before read is not read again.
			fp.Batches = fp.Batches[:0]
			for _, b := range data.Batches {
				if served && total+b.Size() > int(budget) {
					// The rest of what was read waits for a read with
					// more room.
					break
				}
				fp.Batches = append(fp.Batches, b)
				total += b.Size()
				served = true
			}
		}
	}
	// A read with nothing yet waits for records, whatever little it asks
	// for: the round is done only once there is something, and as much of
	// it as the read wants.
	return failed || total > 0 && total >= int(max(req.MinBytes, 0))
}

// planRead works out what a round reads of one partition: the bytes of the
// batches it gives back, in the order it gives them. A partition's first
// batch comes back however large, and one after it while it fits in what the
// partition asks for; once the read has given back a batch, of this
// partition or another, a batch comes back only while it fits in what is
// left of the budget. total is what the partitions before were worked out
// to give back, and served whether any was. first is the window of the
// partition's batches from the offset, had already; another is read only
// where the first is not enough to tell.
func (e *Engine) planRead(ctx context.Context, job fetchJob, first []domain.BatchExtent, budget, total int, served bool) (int, error) {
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
				return size, nil
			}
			size, total, served = size+x.Size, total+x.Size, true
			offset = x.Last + 1
			if size >= job.maxBytes {
				return size, nil
			}
		}
		// A window that is not full came to the end of the log.
		if len(extents) < extentWindow {
			return size, nil
		}
		var err error
		if extents, err = e.store.Extents(ctx, job.ref, offset, extentWindow); err != nil {
			return 0, err
		}
	}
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
