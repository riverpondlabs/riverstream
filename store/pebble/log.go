package pebble

import (
	"context"
	"encoding/binary"

	"github.com/cockroachdb/pebble/v2"
	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// partitionRow is a partition as the store keeps it: its stream's id, and
// the watermarks of its log.
type partitionRow struct {
	id domain.ID
	domain.Watermarks
}

// partition finds a partition. It works on the store and on a snapshot.
func partition(r reader, ref domain.PartitionRef) (partitionRow, error) {
	stream, err := loadStream(r, ref.Stream)
	if err != nil {
		return partitionRow{}, err
	}
	if ref.Partition < 0 || ref.Partition >= stream.Partitions {
		return partitionRow{}, errors.New(errors.UnknownPartition, "partition %d of stream %q", ref.Partition, ref.Stream)
	}
	v, ok, err := get(r, watermarksKey(stream.ID, ref.Partition))
	if err != nil {
		return partitionRow{}, err
	}
	if !ok {
		return partitionRow{}, errors.New(errors.Unavailable, "the watermarks of partition %d of stream %q are not kept", ref.Partition, ref.Stream)
	}
	w, err := decodeWatermarks(v)
	if err != nil {
		return partitionRow{}, err
	}
	return partitionRow{id: stream.ID, Watermarks: w}, nil
}

// atOffset fails with errors.OffsetOutOfRange when offset is not one a read
// takes: between the log start offset and the log end offset, both included.
func (p partitionRow) atOffset(offset int64) error {
	if offset < p.LogStartOffset || offset > p.LogEndOffset {
		return errors.New(errors.OffsetOutOfRange, "offset %d is outside the log, which runs from %d to %d", offset, p.LogStartOffset, p.LogEndOffset)
	}
	return nil
}

// extent is where a batch reaches and how large it is, as its header says
// it is.
func (h batchHeader) extent() domain.BatchExtent {
	return domain.BatchExtent{First: h.first, Last: h.last, Size: h.size}
}

// A batch is kept in two records that differ by the prefix alone: its bytes,
// and a header that says where it ends, what its latest timestamp is and how
// large it is. A scan that looks for an offset or a timestamp reads the
// headers alone, and the bytes of a batch are read only to be returned.
type batchHeader struct {
	first        int64
	last         int64
	maxTimestamp int64
	size         int
}

// headerLen is how many bytes a batch's header takes.
const headerLen = 2*offsetLen + partitionLen

// encodeHeader writes a batch's header.
func encodeHeader(h batchHeader) []byte {
	v := make([]byte, headerLen)
	binary.BigEndian.PutUint64(v, uint64(h.last))
	binary.BigEndian.PutUint64(v[offsetLen:], uint64(h.maxTimestamp))
	binary.BigEndian.PutUint32(v[2*offsetLen:], uint32(h.size))
	return v
}

// decodeHeader reads the header of the batch that starts at an offset.
func decodeHeader(v []byte, first int64) (batchHeader, error) {
	if len(v) != headerLen {
		return batchHeader{}, errors.New(errors.Unavailable, "the header of the batch at offset %d has %d bytes, not %d", first, len(v), headerLen)
	}
	return batchHeader{
		first:        first,
		last:         int64(binary.BigEndian.Uint64(v)),
		maxTimestamp: int64(binary.BigEndian.Uint64(v[offsetLen:])),
		size:         int(binary.BigEndian.Uint32(v[2*offsetLen:])),
	}, nil
}

// headers steps over the headers of a partition's batches, in offset order.
type headers struct {
	iter   *pebble.Iterator
	prefix []byte
}

// headersOf returns the headers of a partition's batches.
func headersOf(r reader, id domain.ID, partition int32) (*headers, error) {
	prefix := partitionPrefix(batchPrefix, id, partition)
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: successor(prefix)})
	if err != nil {
		return nil, wrap(err)
	}
	return &headers{iter: iter, prefix: prefix}, nil
}

func (h *headers) close() {
	closeIter(h.iter)
}

// key is the key of the batch that starts at an offset.
func (h *headers) key(offset int64) []byte {
	return binary.BigEndian.AppendUint64(append([]byte(nil), h.prefix...), uint64(offset))
}

// at positions at the first batch that starts at or after the offset.
func (h *headers) at(offset int64) (batchHeader, bool, error) {
	return h.read(h.iter.SeekGE(h.key(offset)))
}

// before positions at the last batch that starts before the offset, which is
// the one that may hold it.
func (h *headers) before(offset int64) (batchHeader, bool, error) {
	return h.read(h.iter.SeekLT(h.key(offset)))
}

// next positions at the batch after the one it is at, or at the first one
// when it is at none.
func (h *headers) next() (batchHeader, bool, error) {
	if h.iter.Valid() {
		return h.read(h.iter.Next())
	}
	return h.read(h.iter.First())
}

// prev positions at the batch before the one it is at, which is none when it
// is at the first. It is called at a batch.
func (h *headers) prev() (batchHeader, bool, error) {
	return h.read(h.iter.Prev())
}

// holding returns the first batch a read from the offset starts with: the
// batch that holds the offset, or the first one after it when the batch
// that starts at or below it ends below it, or there is none such. The batch
// is returned whole: a reader drops the records below the offset itself.
func (h *headers) holding(offset int64) (batchHeader, bool, error) {
	header, ok, err := h.before(offset + 1)
	if err != nil || (ok && header.last >= offset) {
		return header, ok, err
	}
	return h.next()
}

// read returns the header the iterator is at, when it is at one.
func (h *headers) read(valid bool) (batchHeader, bool, error) {
	if err := h.iter.Error(); err != nil {
		return batchHeader{}, false, wrap(err)
	}
	if !valid {
		return batchHeader{}, false, nil
	}
	first, ok := offsetOf(h.iter.Key())
	if !ok {
		return batchHeader{}, false, errors.New(errors.Unavailable, "a key in the log of a partition has %d bytes", len(h.iter.Key()))
	}
	v, err := h.iter.ValueAndErr()
	if err != nil {
		return batchHeader{}, false, wrap(err)
	}
	header, err := decodeHeader(v, first)
	return header, err == nil, err
}

// stored loads the batch at an offset as its header says it is: the batch
// the bytes spell out starts and ends where the header does.
func stored(r reader, id domain.ID, partition int32, h batchHeader) (*record.Batch, error) {
	v, ok, err := get(r, batchAt(dataPrefix, id, partition, h.first))
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New(errors.Unavailable, "the bytes of the batch at offset %d are not kept", h.first)
	}
	batch, err := record.Parse(v)
	if err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "the batch stored at offset %d", h.first)
	}
	if batch.BaseOffset() != h.first || batch.LastOffset() != h.last {
		return nil, errors.New(errors.Unavailable, "the batch stored at offset %d says it runs to %d, where the header says %d", h.first, batch.LastOffset(), h.last)
	}
	return batch, nil
}

// recordsOf reads the records of the batch at an offset.
func recordsOf(r reader, id domain.ID, partition int32, h batchHeader) ([]record.Record, error) {
	batch, err := stored(r, id, partition, h)
	if err != nil {
		return nil, err
	}
	records, err := batch.Records()
	if err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "the records of the batch stored at offset %d", h.first)
	}
	return records, nil
}

// putBatch writes a batch, its bytes and its header, into a write.
func putBatch(tx *writes, id domain.ID, partition int32, batch *record.Batch) {
	tx.set(batchAt(batchPrefix, id, partition, batch.BaseOffset()), encodeHeader(batchHeader{
		first:        batch.BaseOffset(),
		last:         batch.LastOffset(),
		maxTimestamp: batch.MaxTimestamp(),
		size:         batch.Size(),
	}))
	// The bytes are copied into the write, so the batch stays the caller's.
	tx.set(batchAt(dataPrefix, id, partition, batch.BaseOffset()), batch.Bytes())
}

// deleteBatches removes every batch that starts in [from, to) of a
// partition, header and bytes.
func deleteBatches(tx *writes, id domain.ID, partition int32, from, to int64) {
	for _, prefix := range []byte{batchPrefix, dataPrefix} {
		tx.deleteRange(batchAt(prefix, id, partition, from), batchAt(prefix, id, partition, to))
	}
}

// Append appends batches to a partition.
func (b *Backend) Append(ctx context.Context, ref domain.PartitionRef, batches []*record.Batch) (domain.AppendResult, error) {
	return write(ctx, b, func(tx *writes) (domain.AppendResult, error) {
		p, err := partition(b.db, ref)
		if err != nil {
			return domain.AppendResult{}, err
		}
		check, err := domain.CheckAppend(p.LogEndOffset, batches, func(producer int64) (*domain.ProducerState, error) {
			return loadProducer(b.db, p.id, ref.Partition, producer)
		})
		if err != nil {
			return domain.AppendResult{}, err
		}
		result := check.Result(p.LogStartOffset)
		if check.Duplicate != nil || len(check.Stored) == 0 {
			// Nothing is appended, and nothing is written.
			return result, nil
		}
		var added int64
		for _, batch := range check.Stored {
			putBatch(tx, p.id, ref.Partition, batch)
			added += int64(batch.Size())
		}
		for producer, state := range check.States {
			tx.set(producerKey(p.id, ref.Partition, producer), encodeProducer(state))
		}
		tx.set(watermarksKey(p.id, ref.Partition), encodeWatermarks(domain.Watermarks{
			LogStartOffset: p.LogStartOffset,
			LogEndOffset:   check.Next,
			SizeBytes:      p.SizeBytes + added,
		}))
		return result, nil
	})
}

// Read returns whole batches from a partition.
func (b *Backend) Read(ctx context.Context, ref domain.PartitionRef, offset int64, limit domain.ReadLimit) (domain.PartitionData, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (domain.PartitionData, error) {
		p, err := partition(snap, ref)
		if err != nil {
			return domain.PartitionData{}, err
		}
		if err = p.atOffset(offset); err != nil {
			return domain.PartitionData{}, err
		}
		data := domain.PartitionData{Watermarks: p.Watermarks}
		if offset == p.LogEndOffset {
			return data, nil
		}
		h, err := headersOf(snap, p.id, ref.Partition)
		if err != nil {
			return domain.PartitionData{}, err
		}
		defer h.close()
		header, ok, err := h.holding(offset)
		size := 0
		for ok && err == nil {
			// One that does not fit is left for the next read, unless it
			// is the first and the limit asks for it regardless.
			if size+header.size > limit.MaxBytes && (len(data.Batches) > 0 || !limit.MinOneBatch) {
				return data, nil
			}
			var batch *record.Batch
			batch, err = stored(snap, p.id, ref.Partition, header)
			if err != nil {
				return domain.PartitionData{}, err
			}
			data.Batches = append(data.Batches, batch)
			size += header.size
			if size >= limit.MaxBytes {
				return data, nil
			}
			header, ok, err = h.next()
		}
		return data, err
	})
}

// Watermarks returns a partition's watermarks.
func (b *Backend) Watermarks(ctx context.Context, ref domain.PartitionRef) (domain.Watermarks, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (domain.Watermarks, error) {
		p, err := partition(snap, ref)
		return p.Watermarks, err
	})
}

// WatermarksMany returns the watermarks of each partition named, in the
// order named, as of one moment. A partition that is not there has its
// error in its place.
func (b *Backend) WatermarksMany(ctx context.Context, refs []domain.PartitionRef) ([]domain.PartitionWatermark, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) ([]domain.PartitionWatermark, error) {
		told := make([]domain.PartitionWatermark, len(refs))
		for i, ref := range refs {
			p, err := partition(snap, ref)
			if err != nil {
				told[i] = domain.PartitionWatermark{Ref: ref, Err: err}
				continue
			}
			told[i] = domain.PartitionWatermark{Ref: ref, Watermarks: p.Watermarks}
		}
		return told, nil
	})
}

// Extents returns where the batches from an offset on reach and how large
// they are, as a read from the offset would return them. The headers alone
// are read.
func (b *Backend) Extents(ctx context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) ([]domain.BatchExtent, error) {
		p, err := partition(snap, ref)
		if err != nil {
			return nil, err
		}
		if err = p.atOffset(offset); err != nil {
			return nil, err
		}
		h, err := headersOf(snap, p.id, ref.Partition)
		if err != nil {
			return nil, err
		}
		defer h.close()
		var extents []domain.BatchExtent
		header, ok, err := h.holding(offset)
		for ok && err == nil && len(extents) < limit {
			extents = append(extents, header.extent())
			header, ok, err = h.next()
		}
		return extents, err
	})
}

// ExtentsBefore returns where the batches that end before an offset reach
// and how large they are, the newest first. The headers alone are read.
func (b *Backend) ExtentsBefore(ctx context.Context, ref domain.PartitionRef, offset int64, limit int) ([]domain.BatchExtent, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) ([]domain.BatchExtent, error) {
		p, err := partition(snap, ref)
		if err != nil {
			return nil, err
		}
		if err = p.atOffset(offset); err != nil {
			return nil, err
		}
		h, err := headersOf(snap, p.id, ref.Partition)
		if err != nil {
			return nil, err
		}
		defer h.close()
		// The batches are taken back from the last one that starts before
		// the offset. The one that holds the offset does not end before
		// it, and is left out.
		var extents []domain.BatchExtent
		header, ok, err := h.before(offset)
		if ok && err == nil && header.last >= offset {
			header, ok, err = h.prev()
		}
		for ok && err == nil && len(extents) < limit {
			extents = append(extents, header.extent())
			header, ok, err = h.prev()
		}
		return extents, err
	})
}

// offsetFound is a record that was looked up, if there is one.
type offsetFound struct {
	offset int64
	at     int64
	found  bool
}

// OffsetForTimestamp returns the first record at or after a timestamp.
func (b *Backend) OffsetForTimestamp(ctx context.Context, ref domain.PartitionRef, timestamp int64) (int64, int64, bool, error) {
	found, err := read(ctx, b, func(snap *pebble.Snapshot) (offsetFound, error) {
		p, err := partition(snap, ref)
		if err != nil {
			return offsetFound{}, err
		}
		h, err := headersOf(snap, p.id, ref.Partition)
		if err != nil {
			return offsetFound{}, err
		}
		defer h.close()
		// Batches do not have to run forward in time, so they are scanned
		// in offset order for the first that can hold the record. A batch
		// whose latest timestamp is older cannot.
		header, ok, err := h.at(p.LogStartOffset)
		for ok && err == nil {
			if header.maxTimestamp >= timestamp {
				var records []record.Record
				records, err = recordsOf(snap, p.id, ref.Partition, header)
				if err != nil {
					break
				}
				for _, r := range records {
					if r.Timestamp >= timestamp {
						return offsetFound{offset: r.Offset, at: r.Timestamp, found: true}, nil
					}
				}
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return offsetFound{}, ctxErr
			}
			header, ok, err = h.next()
		}
		return offsetFound{}, err
	})
	return found.offset, found.at, found.found, err
}

// latestRecord is the first record with a partition's latest timestamp, if
// the partition has records.
type latestRecord struct {
	offset    int64
	timestamp int64
	found     bool
}

// MaxTimestamp returns the first record with the partition's latest
// timestamp.
func (b *Backend) MaxTimestamp(ctx context.Context, ref domain.PartitionRef) (int64, int64, bool, error) {
	latest, err := read(ctx, b, func(snap *pebble.Snapshot) (latestRecord, error) {
		p, err := partition(snap, ref)
		if err != nil {
			return latestRecord{}, err
		}
		h, err := headersOf(snap, p.id, ref.Partition)
		if err != nil {
			return latestRecord{}, err
		}
		defer h.close()
		// The batch with the latest timestamp, the earliest of those that
		// tie, holds the first record with it.
		var top batchHeader
		have := false
		header, ok, err := h.at(p.LogStartOffset)
		for ok && err == nil {
			if !have || header.maxTimestamp > top.maxTimestamp {
				top, have = header, true
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return latestRecord{}, ctxErr
			}
			header, ok, err = h.next()
		}
		if err != nil {
			return latestRecord{}, err
		}
		if !have {
			return latestRecord{}, nil
		}
		var records []record.Record
		records, err = recordsOf(snap, p.id, ref.Partition, top)
		if err != nil {
			return latestRecord{}, err
		}
		for _, r := range records {
			if r.Timestamp == top.maxTimestamp {
				return latestRecord{offset: r.Offset, timestamp: top.maxTimestamp, found: true}, nil
			}
		}
		return latestRecord{}, errors.New(errors.Unavailable, "the batch stored at offset %d has no record at its latest timestamp %d", top.first, top.maxTimestamp)
	})
	return latest.offset, latest.timestamp, latest.found, err
}

// Truncate removes the records below an offset.
func (b *Backend) Truncate(ctx context.Context, ref domain.PartitionRef, newLogStart int64) (domain.Watermarks, error) {
	return write(ctx, b, func(tx *writes) (domain.Watermarks, error) {
		p, err := partition(b.db, ref)
		if err != nil {
			return domain.Watermarks{}, err
		}
		if newLogStart < 0 || newLogStart > p.LogEndOffset {
			return domain.Watermarks{}, errors.New(errors.OffsetOutOfRange, "log start offset %d is outside the log, which ends at %d", newLogStart, p.LogEndOffset)
		}
		h, err := headersOf(b.db, p.id, ref.Partition)
		if err != nil {
			return domain.Watermarks{}, err
		}
		defer h.close()
		// Every batch that ends below the cut goes, which its header says
		// without the batch being read. The cut may fall inside the first
		// batch after them, which is then kept from where the log starts, as
		// a batch of its own, so that no batch holds a record below it.
		var removed int64
		var cut *record.Batch
		header, ok, err := h.at(p.LogStartOffset)
		for ok && err == nil && header.first < newLogStart {
			if header.last < newLogStart {
				removed += int64(header.size)
				header, ok, err = h.next()
				continue
			}
			cut, err = cutBatch(b.db, p.id, ref.Partition, header, newLogStart)
			if err != nil {
				return domain.Watermarks{}, err
			}
			removed += int64(header.size - cut.Size())
			break
		}
		if err != nil {
			return domain.Watermarks{}, err
		}
		deleteBatches(tx, p.id, ref.Partition, 0, newLogStart)
		if cut != nil {
			putBatch(tx, p.id, ref.Partition, cut)
		}
		// The idempotent producers whose every batch is gone are forgotten
		// with them.
		if err := forgetProducers(b.db, tx, p.id, ref.Partition, func(latest int64) bool { return latest < newLogStart }); err != nil {
			return domain.Watermarks{}, err
		}
		w := domain.Watermarks{LogStartOffset: max(p.LogStartOffset, newLogStart), LogEndOffset: p.LogEndOffset, SizeBytes: p.SizeBytes - removed}
		tx.set(watermarksKey(p.id, ref.Partition), encodeWatermarks(w))
		return w, nil
	})
}

// cutBatch keeps the part of the batch that straddles an offset from the
// offset on.
func cutBatch(r reader, id domain.ID, partition int32, h batchHeader, offset int64) (*record.Batch, error) {
	batch, err := stored(r, id, partition, h)
	if err != nil {
		return nil, err
	}
	rest, err := batch.From(offset)
	if err != nil {
		return nil, errors.Wrap(err, errors.CorruptRecord)
	}
	return rest, nil
}

// Replace swaps a range of batches for others.
func (b *Backend) Replace(ctx context.Context, ref domain.PartitionRef, from, to int64, batches []*record.Batch) error {
	return update(ctx, b, func(tx *writes) error {
		p, err := partition(b.db, ref)
		if err != nil {
			return err
		}
		if from < p.LogStartOffset || from >= to || to > p.LogEndOffset {
			return errors.New(errors.InvalidArgument, "range [%d, %d) is not inside the log [%d, %d)", from, to, p.LogStartOffset, p.LogEndOffset)
		}
		h, err := headersOf(b.db, p.id, ref.Partition)
		if err != nil {
			return err
		}
		defer h.close()
		// A batch that straddles an end of the range cannot be swapped
		// whole. It is the last one that starts before the end, if that
		// one reaches past it.
		var straddling batchHeader
		var ok bool
		for _, edge := range []int64{from, to} {
			straddling, ok, err = h.before(edge)
			if err != nil {
				return err
			}
			if ok && straddling.last >= edge {
				return errors.New(errors.InvalidArgument, "the batch at [%d, %d] straddles the range [%d, %d)", straddling.first, straddling.last, from, to)
			}
		}
		last := from - 1
		for _, batch := range batches {
			if batch.BaseOffset() <= last || batch.LastOffset() >= to {
				return errors.New(errors.InvalidArgument, "the batch at [%d, %d] does not fit in the range [%d, %d) after the batch that ends at %d", batch.BaseOffset(), batch.LastOffset(), from, to, last)
			}
			last = batch.LastOffset()
		}
		// What goes is known by its headers, so its size is counted
		// without it being read.
		var removed int64
		header, ok, err := h.at(from)
		for ok && err == nil && header.first < to {
			removed += int64(header.size)
			header, ok, err = h.next()
		}
		if err != nil {
			return err
		}

		deleteBatches(tx, p.id, ref.Partition, from, to)
		var added int64
		for _, batch := range batches {
			putBatch(tx, p.id, ref.Partition, batch)
			added += int64(batch.Size())
		}
		// The idempotent producer state of a batch that was replaced is
		// forgotten with it.
		if err := forgetProducers(b.db, tx, p.id, ref.Partition, func(latest int64) bool { return from <= latest && latest < to }); err != nil {
			return err
		}
		start := p.LogStartOffset
		if from == p.LogStartOffset {
			start = to
			if len(batches) > 0 {
				start = batches[0].BaseOffset()
			}
		}
		tx.set(watermarksKey(p.id, ref.Partition), encodeWatermarks(domain.Watermarks{
			LogStartOffset: start,
			LogEndOffset:   p.LogEndOffset,
			SizeBytes:      p.SizeBytes + added - removed,
		}))
		return nil
	})
}

// forgetProducers deletes the state of the idempotent producers of a
// partition whose latest batch is one that gone says is no more.
func forgetProducers(r reader, tx *writes, id domain.ID, partition int32, gone func(latest int64) bool) error {
	prefix := partitionPrefix(producerPrefix, id, partition)
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: successor(prefix)})
	if err != nil {
		return wrap(err)
	}
	defer closeIter(iter)
	var latest int64
	for iter.First(); iter.Valid(); iter.Next() {
		latest, err = latestOf(iter)
		if err != nil {
			return err
		}
		if gone(latest) {
			// Delete copies the key into the write.
			tx.delete(iter.Key())
		}
	}
	return wrap(iter.Error())
}

// latestOf reads the latest offset of the producer whose key the iterator is
// at. A record that is not as it should be is an error rather than a producer
// silently kept.
func latestOf(iter *pebble.Iterator) (int64, error) {
	producer, ok := producerOf(iter.Key())
	if !ok {
		return 0, errors.New(errors.Unavailable, "a key in the producers of a partition has %d bytes", len(iter.Key()))
	}
	v, err := iter.ValueAndErr()
	if err != nil {
		return 0, wrap(err)
	}
	state, err := decodeProducer(v, producer)
	if err != nil {
		return 0, err
	}
	return state.LatestOffset(), nil
}
