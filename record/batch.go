package record

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// HeaderLen is the size in bytes of a record batch header: the part of a
// batch that precedes its records.
const HeaderLen = 61

// fixedBodyLen is the number of bytes from after the batch length field to
// the first record. A batch's length field counts these bytes and its records.
const fixedBodyLen = 49

// magic is the message format version this package decodes: the one with a
// 57-byte header and varint-encoded records.
const magic byte = 2

// Byte offsets of the fields of a batch header.
const (
	offBaseOffset      = 0
	offBatchLength     = 8
	offLeaderEpoch     = 12
	offMagic           = 16
	offCRC             = 17
	offAttributes      = 21
	offLastOffsetDelta = 23
	offFirstTimestamp  = 27
	offMaxTimestamp    = 35
	offProducerID      = 43
	offProducerEpoch   = 51
	offBaseSequence    = 53
	offRecordCount     = 57
)

// crcTable is used for the batch checksum, a CRC-32C over the bytes from the
// attributes to the end of the batch.
var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Decoding budget.
const (
	// DefaultMaxDecodedBytes bounds what decoding a batch may allocate when
	// the caller sets no limit: the decoded record bytes plus a fixed cost
	// per record and per header.
	DefaultMaxDecodedBytes = 100 << 20

	// recordOverhead and headerOverhead are the fixed costs charged per
	// record and per header. They are the sizes of the Go structs, which a
	// test asserts.
	recordOverhead = 88
	headerOverhead = 40

	// minRecordSize is the smallest number of bytes a record can take on
	// the wire: its length, attributes, timestamp delta, offset delta, key
	// length, value length and header count.
	minRecordSize = 7

	// maxPreallocRecords and maxPreallocHeaders bound what decoding
	// allocates up front, since a count read from the batch is not trusted.
	maxPreallocRecords = 1024
	maxPreallocHeaders = 64
)

// Batch is a record batch: the unit in which records are appended to a log,
// read back from it and expired.
//
// A Batch is immutable once it has been parsed or built. Every method that
// seems to change one, such as Rebased or WithLogAppendTime, returns a new
// batch instead, so batches are safe to share between goroutines.
type Batch struct {
	// baseOffset is the offset of the batch's first record.
	baseOffset int64
	// partitionLeaderEpoch is the epoch the producer stamped the batch
	// with. The log stores it but does not interpret it.
	partitionLeaderEpoch int32
	// attributes carries the compression codec, the timestamp type and the
	// transactional and control flags.
	attributes Attributes
	// lastOffsetDelta is the offset of the last record minus baseOffset,
	// or -1 for a control batch.
	lastOffsetDelta int32
	// firstTimestamp is the timestamp of the first record in milliseconds
	// since the epoch. For a log append time batch, it is the time the log
	// appended the batch.
	firstTimestamp int64
	// maxTimestamp is the largest timestamp of the batch in milliseconds
	// since the epoch.
	maxTimestamp int64
	// producerID, producerEpoch and baseSequence give an idempotent
	// producer's place in its sequence of batches. All three are -1 for a
	// producer that is neither idempotent nor transactional.
	producerID    int64
	producerEpoch int16
	baseSequence  int32
	// recordCount is how many records the batch holds, as its header says.
	// It is one more than lastOffsetDelta, which the records are checked
	// against as they are decoded.
	recordCount int32

	// raw is the encoded batch.
	raw []byte
}

// BaseOffset is the offset of the batch's first record.
func (b *Batch) BaseOffset() int64 { return b.baseOffset }

// PartitionLeaderEpoch is the epoch the producer stamped the batch with.
func (b *Batch) PartitionLeaderEpoch() int32 { return b.partitionLeaderEpoch }

// Attributes carries the compression codec, the timestamp type and the
// transactional and control flags.
func (b *Batch) Attributes() Attributes { return b.attributes }

// LastOffsetDelta is the offset of the last record minus BaseOffset, or -1
// for a control batch.
func (b *Batch) LastOffsetDelta() int32 { return b.lastOffsetDelta }

// FirstTimestamp is the timestamp of the first record in milliseconds since
// the epoch.
func (b *Batch) FirstTimestamp() int64 { return b.firstTimestamp }

// MaxTimestamp is the largest timestamp of the batch in milliseconds since
// the epoch.
func (b *Batch) MaxTimestamp() int64 { return b.maxTimestamp }

// ProducerID is the idempotent producer's id, or -1 when it has none.
func (b *Batch) ProducerID() int64 { return b.producerID }

// ProducerEpoch is the idempotent producer's epoch, or -1 when it has none.
func (b *Batch) ProducerEpoch() int16 { return b.producerEpoch }

// BaseSequence is the sequence number of the batch's first record, or -1
// when it is not an idempotent producer's.
func (b *Batch) BaseSequence() int32 { return b.baseSequence }

// RecordCount is how many records the batch's header says it holds.
func (b *Batch) RecordCount() int32 { return b.recordCount }

// Parse parses the one record batch that makes up data. The returned Batch
// aliases data, so the caller must not modify data afterwards; Clone makes a
// copy that shares no memory.
func Parse(data []byte) (*Batch, error) {
	if len(data) < HeaderLen {
		return nil, corruptf("%d bytes is shorter than the %d-byte header", len(data), HeaderLen)
	}
	length := int(int32(binary.BigEndian.Uint32(data[offBatchLength:])))
	if length < fixedBodyLen {
		return nil, corruptf("batch length %d is shorter than the %d-byte header tail", length, fixedBodyLen)
	}
	if total := offBatchLength + 4 + length; total != len(data) {
		if total < len(data) {
			return nil, corruptf("%d-byte batch is followed by %d trailing bytes", total, len(data)-total)
		}
		return nil, corruptf("%d bytes is shorter than the %d bytes the batch length declares", len(data), total)
	}
	if data[offMagic] != magic {
		return nil, corruptf("message format version %d is not 2", data[offMagic])
	}
	stored := binary.BigEndian.Uint32(data[offCRC:])
	computed := crc32.Checksum(data[offAttributes:], crcTable)
	if stored != computed {
		return nil, fmt.Errorf("%w: the batch stores %#08x and its bytes sum to %#08x", ErrCRCMismatch, stored, computed)
	}
	return &Batch{
		baseOffset:           int64(binary.BigEndian.Uint64(data[offBaseOffset:])),
		partitionLeaderEpoch: int32(binary.BigEndian.Uint32(data[offLeaderEpoch:])),
		attributes:           Attributes(int16(binary.BigEndian.Uint16(data[offAttributes:]))),
		lastOffsetDelta:      int32(binary.BigEndian.Uint32(data[offLastOffsetDelta:])),
		firstTimestamp:       int64(binary.BigEndian.Uint64(data[offFirstTimestamp:])),
		maxTimestamp:         int64(binary.BigEndian.Uint64(data[offMaxTimestamp:])),
		producerID:           int64(binary.BigEndian.Uint64(data[offProducerID:])),
		producerEpoch:        int16(binary.BigEndian.Uint16(data[offProducerEpoch:])),
		baseSequence:         int32(binary.BigEndian.Uint32(data[offBaseSequence:])),
		recordCount:          int32(binary.BigEndian.Uint32(data[offRecordCount:])),
		raw:                  data,
	}, nil
}

// Clone returns a copy of the batch that shares no memory with b, and so
// stays valid when the buffer b was parsed from is reused.
func (b *Batch) Clone() *Batch {
	clone := *b
	clone.raw = bytes.Clone(b.raw)
	return &clone
}

// ParseFirst parses the batch at the start of data, where more batches may
// follow it, and returns what follows the batch. The returned Batch aliases
// data as Parse's does.
func ParseFirst(data []byte) (*Batch, []byte, error) {
	// A batch's length field counts the bytes after it up to the batch's
	// end, which is where the next one starts.
	const upTo = offBatchLength + 4
	if len(data) < upTo {
		return nil, nil, corruptf("%d bytes is shorter than the %d bytes up to a batch's length", len(data), upTo)
	}
	length := int(int32(binary.BigEndian.Uint32(data[offBatchLength:])))
	if length < fixedBodyLen {
		return nil, nil, corruptf("batch length %d is shorter than the %d-byte header tail", length, fixedBodyLen)
	}
	total := upTo + length
	if total > len(data) {
		return nil, nil, corruptf("%d bytes is shorter than the %d bytes the batch length declares", len(data), total)
	}
	batch, err := Parse(data[:total])
	return batch, data[total:], err
}

// Bytes returns the encoded batch. The caller must not modify it.
func (b *Batch) Bytes() []byte {
	return b.raw
}

// AppendTo appends the encoded batch to dst.
func (b *Batch) AppendTo(dst []byte) ([]byte, error) {
	return append(dst, b.raw...), nil
}

// Size returns the size of the encoded batch in bytes.
func (b *Batch) Size() int {
	return len(b.raw)
}

// LastOffset returns the offset of the batch's last record. A control batch
// marks a position rather than holding records, so its last offset is one
// below its base offset.
func (b *Batch) LastOffset() int64 {
	return b.baseOffset + int64(b.lastOffsetDelta)
}

// WithLogAppendTime returns a batch stamped with the time the log appended
// it, in milliseconds since the epoch. Only the header differs: readers of a
// log append time batch take each record's timestamp from the header and
// ignore the deltas. The batch it is called on, and the bytes it was parsed
// from, are left alone. It returns b itself when it already carries the
// timestamp.
func (b *Batch) WithLogAppendTime(ts int64) *Batch {
	if b.attributes.TimestampType() == LogAppendTime && b.firstTimestamp == ts && b.maxTimestamp == ts {
		return b
	}
	raw := bytes.Clone(b.raw)
	attrs := b.attributes.WithTimestampType(LogAppendTime)
	binary.BigEndian.PutUint16(raw[offAttributes:], uint16(attrs))
	binary.BigEndian.PutUint64(raw[offFirstTimestamp:], uint64(ts))
	binary.BigEndian.PutUint64(raw[offMaxTimestamp:], uint64(ts))
	putCRC(raw)

	return &Batch{
		baseOffset:           b.baseOffset,
		partitionLeaderEpoch: b.partitionLeaderEpoch,
		attributes:           attrs,
		lastOffsetDelta:      b.lastOffsetDelta,
		firstTimestamp:       ts,
		maxTimestamp:         ts,
		producerID:           b.producerID,
		producerEpoch:        b.producerEpoch,
		baseSequence:         b.baseSequence,
		recordCount:          b.recordCount,
		raw:                  raw,
	}
}

// Rebased returns a batch whose first record is at baseOffset. The records
// are the same; only the base offset in the header, and with it the checksum,
// differ. The batch it is called on is left alone, and so is the buffer it was
// parsed from. It returns b itself when the offset is already the batch's.
func (b *Batch) Rebased(baseOffset int64) *Batch {
	if b.baseOffset == baseOffset {
		return b
	}
	rebased := b.Clone()
	rebased.baseOffset = baseOffset
	binary.BigEndian.PutUint64(rebased.raw[offBaseOffset:], uint64(baseOffset))
	putCRC(rebased.raw)
	return rebased
}

// From returns a batch of the records of b that are at offset or after it,
// written as a batch of their own that starts at the offset, with the codec,
// the timestamp type and the producer of b. It is b itself when b holds no
// record before offset, and fails with ErrCorrupt when it holds none at or
// after it.
//
// A log that is cut inside a batch keeps the rest of it with From, so that
// no batch of the log holds a record below its start.
func (b *Batch) From(offset int64) (*Batch, error) {
	if b.baseOffset >= offset {
		return b, nil
	}
	if offset > b.LastOffset() {
		return nil, corruptf("no record is at or after offset %d in the batch at [%d, %d]", offset, b.baseOffset, b.LastOffset())
	}
	records, err := b.Records()
	if err != nil {
		return nil, err
	}
	first := offset - b.baseOffset
	kept := records[first:]
	if kept[0].Offset != offset {
		return nil, corruptf("no record is at offset %d in the batch at [%d, %d]", offset, b.baseOffset, b.LastOffset())
	}
	builder := NewBuilder().SetCompression(b.attributes.Codec()).SetTimestampType(b.attributes.TimestampType())
	if b.producerID >= 0 {
		// The sequence goes on from the first record kept.
		builder.SetProducer(b.producerID, b.producerEpoch, b.baseSequence+int32(first))
	}
	for _, r := range kept {
		builder.Add(int32(r.Offset-offset), r.Timestamp-kept[0].Timestamp, r.Key, r.Value, r.Headers)
	}
	return builder.Build(offset, kept[0].Timestamp)
}

// Records returns the records of the batch with their offsets and timestamps
// resolved, decoding them within DefaultMaxDecodedBytes. The records alias
// the batch, so the caller must not modify them.
func (b *Batch) Records() ([]Record, error) {
	return b.RecordsLimit(DefaultMaxDecodedBytes)
}

// RecordsLimit is Records that allows the decoded records to occupy at most
// limit bytes: the decoded record bytes plus a fixed cost per record and per
// header. A compressed batch that would decode to more than that fails with
// ErrTooLarge rather than allocating it.
func (b *Batch) RecordsLimit(limit int) ([]Record, error) {
	records, _, err := b.RecordsLimitCost(limit)
	return records, err
}

// RecordsLimitCost is RecordsLimit that also returns what the records occupy,
// as the limit counts it. A caller that spends one budget over the batches of
// a request has the cost to take from it.
func (b *Batch) RecordsLimitCost(limit int) ([]Record, int, error) {
	if limit <= 0 {
		return nil, 0, tooLarge(limit)
	}
	body, err := decompress(b.raw[HeaderLen:], b.attributes.Codec(), limit)
	if err != nil {
		return nil, 0, err
	}
	return b.decodeRecords(body, limit)
}

// Keyed is one record of a batch as KeyOffsets sees it: the offset it is at
// and the key it carries, which is nil for a record with none.
type Keyed struct {
	Offset int64
	Key    []byte
}

// KeyOffsets reads where each record of the batch is and what key it
// carries, within the limit. It decodes what it has to and no more: a
// record's value and headers are stepped over rather than materialized, so
// that a caller building an index of a log's keys holds the keys and not the
// values. The keys alias the batch's decoded bytes, which are valid until
// the next call on the batch: a caller that keeps them copies them.
func (b *Batch) KeyOffsets(limit int) ([]Keyed, error) {
	if limit <= 0 {
		return nil, tooLarge(limit)
	}
	body, err := decompress(b.raw[HeaderLen:], b.attributes.Codec(), limit)
	if err != nil {
		return nil, err
	}
	cost := len(body)
	out := make([]Keyed, 0, min(len(body)/minRecordSize, maxPreallocRecords))
	last := b.LastOffset()
	for len(body) > 0 {
		r, n, err := b.decodeRecord(body)
		if err != nil {
			return nil, err
		}
		body = body[n:]
		cost += recordOverhead
		if cost > limit {
			return nil, tooLarge(limit)
		}
		if r.Offset > last {
			return nil, corruptf("record offset %d is past the last offset %d of the batch", r.Offset, last)
		}
		out = append(out, Keyed{Offset: r.Offset, Key: r.Key})
	}
	if int32(len(out)) != b.recordCount {
		return nil, corruptf("%d records, where the header says %d", len(out), b.recordCount)
	}
	return out, nil
}

// Record is one record of a batch.
type Record struct {
	// Offset is the record's offset in its log.
	Offset int64
	// Timestamp is the record's timestamp in milliseconds since the epoch.
	Timestamp int64
	// Key is the record's key, or nil when it has none.
	Key []byte
	// Value is the record's value, or nil when the record is a tombstone
	// that removes the record whose key it carries.
	Value []byte
	// Headers are the record's headers, in the order the producer wrote them.
	Headers []Header
}

// Header is a record header: a key with an optional value.
type Header struct {
	// Key is the header's name.
	Key string
	// Value is the header's value, or nil when it has none.
	Value []byte
}

// decodeRecords decodes the records of body, which is already decompressed,
// and charges them against limit.
func (b *Batch) decodeRecords(body []byte, limit int) ([]Record, int, error) {
	records := make([]Record, 0, min(len(body)/minRecordSize, maxPreallocRecords))
	cost := len(body)
	last := b.LastOffset()
	for len(body) > 0 {
		r, n, err := b.decodeRecord(body)
		if err != nil {
			return nil, 0, err
		}
		body = body[n:]
		cost += recordOverhead + headerOverhead*len(r.Headers)
		if cost > limit {
			return nil, 0, tooLarge(limit)
		}
		if r.Offset > last {
			return nil, 0, corruptf("record offset %d is past the last offset %d of the batch", r.Offset, last)
		}
		records = append(records, r)
	}
	if int32(len(records)) != b.recordCount {
		return nil, 0, corruptf("%d records, where the header says %d", len(records), b.recordCount)
	}
	if len(records) > 0 && !b.attributes.Control() && records[len(records)-1].Offset != last {
		return nil, 0, corruptf("the last record is at offset %d, not at the last offset %d of the batch", records[len(records)-1].Offset, last)
	}
	return records, cost, nil
}

// decodeRecord decodes the record at the start of body and returns it with
// its size in bytes.
func (b *Batch) decodeRecord(body []byte) (Record, int, error) {
	length, n, err := readVarint(body)
	if err != nil {
		return Record{}, 0, err
	}
	if length < 0 {
		return Record{}, 0, corruptf("record length %d is negative", length)
	}
	if int(length) > len(body)-n {
		return Record{}, 0, corruptf("record of %d bytes exceeds the %d bytes left", length, len(body)-n)
	}
	end := n + int(length)
	r, err := b.decodeRecordBody(body[n:end])
	if err != nil {
		return Record{}, 0, err
	}
	return r, end, nil
}

// decodeRecordBody decodes the fields of one record. A record must consume
// exactly the bytes its length declares.
func (b *Batch) decodeRecordBody(p []byte) (Record, error) {
	if len(p) < 1 {
		return Record{}, corruptf("record has no attributes byte")
	}
	// The record's own attributes byte is unused.
	p = p[1:]

	timestampDelta, n, err := readVarlong(p)
	if err != nil {
		return Record{}, err
	}
	p = p[n:]
	offsetDelta, n, err := readVarint(p)
	if err != nil {
		return Record{}, err
	}
	p = p[n:]
	key, p, err := readBytes(p)
	if err != nil {
		return Record{}, err
	}
	value, p, err := readBytes(p)
	if err != nil {
		return Record{}, err
	}
	count, n, err := readVarint(p)
	if err != nil {
		return Record{}, err
	}
	p = p[n:]
	if count < 0 {
		return Record{}, corruptf("record has a negative header count %d", count)
	}
	// Every header is at least two bytes long, a key length and a value
	// length, so a larger count cannot fit.
	if int64(count)*2 > int64(len(p)) {
		return Record{}, corruptf("%d headers cannot fit in the %d bytes left", count, len(p))
	}
	headers := make([]Header, 0, min(int(count), maxPreallocHeaders))
	for range count {
		var h Header
		h.Key, p, err = readString(p)
		if err != nil {
			return Record{}, err
		}
		h.Value, p, err = readBytes(p)
		if err != nil {
			return Record{}, err
		}
		headers = append(headers, h)
	}
	if len(p) != 0 {
		return Record{}, corruptf("record has %d bytes more than its length declares", len(p))
	}

	offset := b.baseOffset + int64(offsetDelta)
	if offset < b.baseOffset {
		return Record{}, corruptf("record offset overflows")
	}
	timestamp := b.firstTimestamp
	if b.attributes.TimestampType() == CreateTime {
		timestamp += timestampDelta
		if (timestampDelta > 0 && timestamp < b.firstTimestamp) || (timestampDelta < 0 && timestamp > b.firstTimestamp) {
			return Record{}, corruptf("record timestamp overflows")
		}
	}
	return Record{Offset: offset, Timestamp: timestamp, Key: key, Value: value, Headers: headers}, nil
}

// readBytes reads a length-prefixed byte array and returns the bytes and what
// follows them. A length of -1 is a null array, which is returned as nil.
func readBytes(p []byte) ([]byte, []byte, error) {
	n, m, err := readVarint(p)
	if err != nil {
		return nil, nil, err
	}
	p = p[m:]
	switch {
	case n < 0:
		return nil, p, nil
	case int(n) <= len(p):
		return p[:n:n], p[n:], nil
	default:
		return nil, nil, corruptf("byte array of %d bytes exceeds the %d bytes left", n, len(p))
	}
}

// readString reads a length-prefixed string and returns it and what follows
// it. A string is never null; a length of -1 is corrupt.
func readString(p []byte) (string, []byte, error) {
	b, rest, err := readBytes(p)
	if err != nil {
		return "", nil, err
	}
	if b == nil {
		return "", nil, corruptf("string is null")
	}
	return string(b), rest, nil
}

// putCRC writes the checksum of the batch's bytes after its CRC field.
func putCRC(raw []byte) {
	binary.BigEndian.PutUint32(raw[offCRC:], crc32.Checksum(raw[offAttributes:], crcTable))
}
