package engine

import (
	"context"
	stderrors "errors"
	"math"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// ProducePartition is what to append to a partition.
type ProducePartition struct {
	// Partition is the partition's number.
	Partition int32
	// Batches are the batches, appended in order and all at once: either
	// every one of them is in the log afterwards, or none is. The first
	// record of the first takes the partition's next offset.
	Batches []*record.Batch
}

// ProduceStream is what to append to the partitions of a stream.
type ProduceStream struct {
	// Name is the stream's name.
	Name string
	// Partitions are the partitions to append to, each with its batches.
	// A partition may appear once.
	Partitions []ProducePartition
}

// ProduceRequest is what to append, to which streams.
type ProduceRequest struct {
	Streams []ProduceStream
}

// PartitionResult is what became of a partition's batches.
type PartitionResult struct {
	// BaseOffset is the offset the first batch's first record took, and -1
	// when nothing was appended.
	BaseOffset int64
	// LogStartOffset and LogEndOffset bound the partition's log after the
	// append. LogStartOffset is -1 when nothing was appended.
	LogStartOffset int64
	LogEndOffset   int64
	// LogAppendTime is the time the log stamped the batch with, in
	// milliseconds since the epoch, when the stream keeps log append
	// times. It is -1 when the stream keeps the producer's timestamps.
	LogAppendTime int64
	// Duplicate is set when an idempotent producer sent a batch it had
	// appended before. Nothing was appended, and the offsets are those of
	// the earlier append.
	Duplicate bool
	// Err is why the batch was not appended.
	Err error
}

// StreamResult is what became of the batches sent to a stream.
type StreamResult struct {
	// Name is the stream's name.
	Name string
	// Partitions are the results, in the order the batches were sent.
	Partitions []PartitionResult
}

// Produce appends a batch to each partition asked, and returns what became
// of each, in the order they were sent. The engine does not return until
// every batch is in the backend or has failed.
//
// A batch is checked against the stream before it is appended: its size
// against the stream's limit, its records against the stream's policy, its
// timestamps against the clock. One that is not taken has its error in its
// result. An error for a stream, such as that it does not exist, is the
// result of each of its partitions. A stream that is not there is made
// before that, with the engine's default partitions, when the engine is set
// to create streams on produce.
func (e *Engine) Produce(ctx context.Context, req ProduceRequest) []StreamResult {
	// A produce in flight is traffic, which a vacuum waits out.
	e.lastAppend.Store(time.Now().UnixNano())
	results := make([]StreamResult, len(req.Streams))
	// What decoding the request's records may occupy is spent over all of
	// its batches, so that many batches cannot each spend the bound of one.
	decoded := e.cfg.MaxDecodedBytesPerRequest
	for i, s := range req.Streams {
		// Every batch of a stream is checked against the same moment.
		now := time.Now()
		results[i] = e.produceStream(ctx, s, now, &decoded)
	}
	return results
}

func (e *Engine) produceStream(ctx context.Context, s ProduceStream, now time.Time, decoded *int) StreamResult {
	result := StreamResult{Name: s.Name, Partitions: make([]PartitionResult, len(s.Partitions))}
	settings, err := e.settingsOf(ctx, s.Name)
	if stderrors.Is(err, errors.UnknownStream) && e.cfg.AutoCreateStreamsOnProduce && canCreateOnDemand(s.Name) {
		// A stream nobody made is made here, as a request for metadata
		// makes it: with the engine's default partitions. Two produces
		// of the same new stream race, and the one that loses makes
		// nothing of it.
		if _, cerr := e.CreateStream(ctx, CreateStreamRequest{Name: s.Name}); cerr != nil && !stderrors.Is(cerr, errors.StreamExists) {
			err = cerr
		} else {
			settings, err = e.settingsOf(ctx, s.Name)
		}
	}
	if err != nil {
		for i := range result.Partitions {
			result.Partitions[i] = failedPartition(err)
		}
		return result
	}
	for i, p := range s.Partitions {
		result.Partitions[i] = e.producePartition(ctx, s.Name, p, settings, now, decoded)
	}
	return result
}

func (e *Engine) producePartition(ctx context.Context, stream string, p ProducePartition, s streamSettings, now time.Time, decoded *int) PartitionResult {
	if len(p.Batches) == 0 {
		return failedPartition(errors.New(errors.InvalidRecord, "there is no batch"))
	}
	// Nothing is appended until every batch has been checked.
	appended := make([]*record.Batch, len(p.Batches))
	for i, batch := range p.Batches {
		checked, err := e.checkBatch(batch, s, now, decoded)
		if err != nil {
			return failedPartition(err)
		}
		appended[i] = checked
	}
	ref := domain.PartitionRef{Stream: stream, Partition: p.Partition}
	result, err := e.store.Append(ctx, ref, appended)
	if err != nil {
		// A stream that is gone behind the engine's back is not cached
		// as one that is there.
		if stderrors.Is(err, errors.UnknownStream) {
			e.cache.remove(stream)
		}
		return failedPartition(err)
	}
	// A reader waiting on the partition is woken by the records, which a
	// duplicate did not add.
	if !result.Duplicate {
		e.notify.wake(ref)
	}
	return PartitionResult{
		BaseOffset:     result.BaseOffset,
		LogStartOffset: result.LogStartOffset,
		LogEndOffset:   result.LogEndOffset,
		LogAppendTime:  logAppendTime(appended[0], s),
		Duplicate:      result.Duplicate,
	}
}

// checkBatch returns the batch as it is appended, once it has been checked
// against the stream's settings, and stamped when the log stamps its own
// time. now is the time the log gives it. decoded is what is left of the
// produce request's budget for decoded records, which what this batch decodes
// to is taken from.
func (e *Engine) checkBatch(batch *record.Batch, s streamSettings, now time.Time, decoded *int) (*record.Batch, error) {
	switch {
	case batch == nil:
		return nil, errors.New(errors.InvalidRecord, "there is no batch")
	case batch.Size() > s.maxMessageBytes:
		return nil, errors.New(errors.RecordTooLarge, "a batch of %d bytes, where the stream takes %d", batch.Size(), s.maxMessageBytes)
	case batch.BaseOffset() != 0:
		return nil, errors.New(errors.InvalidRecord, "its base offset is %d, where a produced batch starts at 0", batch.BaseOffset())
	case batch.Attributes().Control(), batch.Attributes().Transactional(), batch.Attributes().Reserved():
		return nil, errors.New(errors.InvalidRecord, "its attributes are %#04x, which mark it as a control or transactional batch, or one of a kind this engine does not know", int16(batch.Attributes()))
	case batch.ProducerID() >= 0 && (batch.ProducerEpoch() < 0 || batch.BaseSequence() < 0):
		return nil, errors.New(errors.InvalidRecord, "it names producer %d without an epoch and a sequence", batch.ProducerID())
	}

	limit := min(e.cfg.MaxDecodedBytes, *decoded)
	if limit <= 0 {
		return nil, errors.New(errors.RecordTooLarge, "the request's records decode to more than %d bytes", e.cfg.MaxDecodedBytesPerRequest)
	}
	records, cost, err := batch.RecordsLimitCost(limit)
	if err != nil {
		if stderrors.Is(err, record.ErrTooLarge) && limit < e.cfg.MaxDecodedBytes {
			return nil, errors.New(errors.RecordTooLarge, "the request's records decode to more than %d bytes", e.cfg.MaxDecodedBytesPerRequest)
		}
		return nil, decodeError(err)
	}
	*decoded -= cost
	// The header says how many records there are, and the records have
	// to agree.
	if len(records) == 0 || int64(len(records)) != int64(batch.LastOffsetDelta())+1 {
		return nil, errors.New(errors.InvalidRecord, "%d records, where its last offset delta says %d", len(records), int64(batch.LastOffsetDelta())+1)
	}

	logStamps := s.timestampType == record.LogAppendTime
	clock := now.UnixMilli()
	for i, r := range records {
		switch {
		case s.compact && r.Key == nil:
			return nil, errors.New(errors.InvalidRecord, "record %d has no key, on a stream that is compacted", i)
		case logStamps:
			// The log's time replaces the producer's, so the
			// producer's is not judged.
		case r.Timestamp == record.NoTimestamp:
			// A record may carry no timestamp at all, which the
			// messages of the format before batches all have. There
			// is none to judge.
		case r.Timestamp < 0:
			return nil, errors.New(errors.InvalidTimestamp, "record %d has the timestamp %d", i, r.Timestamp)
		case clock-r.Timestamp > s.timestampBeforeMaxMS:
			return nil, errors.New(errors.InvalidTimestamp, "record %d has the timestamp %d, more than %s behind", i, r.Timestamp, durationOf(s.timestampBeforeMaxMS))
		case r.Timestamp-clock > s.timestampAfterMaxMS:
			return nil, errors.New(errors.InvalidTimestamp, "record %d has the timestamp %d, more than %s ahead", i, r.Timestamp, durationOf(s.timestampAfterMaxMS))
		case s.compact && i > 0 && r.Timestamp < records[i-1].Timestamp:
			return nil, errors.New(errors.InvalidRecord, "record %d has the timestamp %d, before the %d of the record before it, on a stream that is compacted", i, r.Timestamp, records[i-1].Timestamp)
		}
	}
	if !logStamps {
		return batch, nil
	}
	return batch.WithLogAppendTime(now.UnixMilli()), nil
}

// decodeError gives a failure to decode a batch its code.
func decodeError(err error) error {
	switch {
	case stderrors.Is(err, record.ErrTooLarge):
		return errors.Wrap(err, errors.RecordTooLarge)
	case stderrors.Is(err, record.ErrCRCMismatch):
		return errors.Wrap(err, errors.CorruptRecord)
	default:
		return errors.Wrap(err, errors.InvalidRecord)
	}
}

// failedPartition is the result of a partition whose batches were not
// appended: no offset was taken, which -1 says.
func failedPartition(err error) PartitionResult {
	return PartitionResult{BaseOffset: -1, LogStartOffset: -1, LogAppendTime: -1, Err: err}
}

func logAppendTime(batch *record.Batch, s streamSettings) int64 {
	if s.timestampType != record.LogAppendTime {
		return -1
	}
	return batch.MaxTimestamp()
}

// durationOf is a limit in milliseconds as a duration, which an error says
// it in. One too long for a duration is the longest there is.
func durationOf(ms int64) time.Duration {
	if ms > math.MaxInt64/int64(time.Millisecond) {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(ms) * time.Millisecond
}
