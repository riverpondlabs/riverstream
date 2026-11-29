package record

import "encoding/binary"

// Builder builds a record batch from records.
//
// Records are added relative to the batch: Add takes each record's offset and
// timestamp as deltas, and Build fixes the base the deltas are added to. That
// lets a caller rebuild a batch from records that keep their original
// offsets, as log compaction does.
//
//	b := record.NewBuilder()
//	b.Add(0, 0, key, value, nil)
//	batch, err := b.Build(42, 1700000000000)
//
// A Builder keeps the key, value and header slices it is given until Build,
// so the caller must not modify them in between.
type Builder struct {
	attributes    Attributes
	producerID    int64
	producerEpoch int16
	baseSequence  int32
	pending       []pendingRecord
}

// pendingRecord is a record waiting to be encoded into a batch.
type pendingRecord struct {
	offsetDelta    int32
	timestampDelta int64
	key            []byte
	value          []byte
	headers        []Header
}

// NewBuilder returns a Builder for an uncompressed batch from a producer that
// is neither idempotent nor transactional.
func NewBuilder() *Builder {
	return &Builder{producerID: -1, producerEpoch: -1, baseSequence: -1}
}

// SetCompression selects the codec the batch's records are compressed with.
// An unknown codec leaves the batch uncompressed.
func (b *Builder) SetCompression(c Codec) *Builder {
	if c.Valid() {
		b.attributes = b.attributes.WithCodec(c)
	}
	return b
}

// SetTimestampType selects who the batch says set its timestamps.
func (b *Builder) SetTimestampType(t TimestampType) *Builder {
	b.attributes = b.attributes.WithTimestampType(t)
	return b
}

// SetProducer identifies the batch as the work of an idempotent producer.
func (b *Builder) SetProducer(id int64, epoch int16, baseSequence int32) *Builder {
	b.producerID = id
	b.producerEpoch = epoch
	b.baseSequence = baseSequence
	return b
}

// Add appends a record whose offset and timestamp are the deltas from the
// base that Build is called with. headers may be nil.
func (b *Builder) Add(offsetDelta int32, timestampDelta int64, key, value []byte, headers []Header) *Builder {
	b.pending = append(b.pending, pendingRecord{
		offsetDelta:    offsetDelta,
		timestampDelta: timestampDelta,
		key:            key,
		value:          value,
		headers:        headers,
	})
	return b
}

// Build encodes the records added so far into a batch whose first offset is
// baseOffset and whose timestamps are relative to baseTimestamp. The Builder
// is empty again afterwards.
func (b *Builder) Build(baseOffset int64, baseTimestamp int64) (*Batch, error) {
	if len(b.pending) == 0 {
		return nil, ErrEmptyBatch
	}
	body := make([]byte, 0, bodySize(b.pending))
	maxDelta := b.pending[0].timestampDelta
	for _, r := range b.pending {
		body = appendRecord(body, r)
		maxDelta = max(maxDelta, r.timestampDelta)
	}
	raw := make([]byte, HeaderLen, HeaderLen+len(body))
	raw, err := compress(raw, b.attributes.Codec(), body)
	if err != nil {
		return nil, err
	}
	batch := &Batch{
		baseOffset:           baseOffset,
		attributes:           b.attributes,
		lastOffsetDelta:      b.pending[len(b.pending)-1].offsetDelta,
		firstTimestamp:       baseTimestamp,
		maxTimestamp:         baseTimestamp + maxDelta,
		producerID:           b.producerID,
		producerEpoch:        b.producerEpoch,
		baseSequence:         b.baseSequence,
		recordCount:          int32(len(b.pending)),
		partitionLeaderEpoch: -1,
		raw:                  raw,
	}
	batch.writeHeader()
	clear(b.pending)
	b.pending = b.pending[:0]
	return batch, nil
}

// writeHeader fills the header of the batch's bytes from its fields.
func (b *Batch) writeHeader() {
	raw := b.raw
	binary.BigEndian.PutUint64(raw[offBaseOffset:], uint64(b.baseOffset))
	binary.BigEndian.PutUint32(raw[offBatchLength:], uint32(len(raw)-offBatchLength-4))
	binary.BigEndian.PutUint32(raw[offLeaderEpoch:], uint32(b.partitionLeaderEpoch))
	raw[offMagic] = magic
	binary.BigEndian.PutUint16(raw[offAttributes:], uint16(b.attributes))
	binary.BigEndian.PutUint32(raw[offLastOffsetDelta:], uint32(b.lastOffsetDelta))
	binary.BigEndian.PutUint64(raw[offFirstTimestamp:], uint64(b.firstTimestamp))
	binary.BigEndian.PutUint64(raw[offMaxTimestamp:], uint64(b.maxTimestamp))
	binary.BigEndian.PutUint64(raw[offProducerID:], uint64(b.producerID))
	binary.BigEndian.PutUint16(raw[offProducerEpoch:], uint16(b.producerEpoch))
	binary.BigEndian.PutUint32(raw[offBaseSequence:], uint32(b.baseSequence))
	binary.BigEndian.PutUint32(raw[offRecordCount:], uint32(b.recordCount))
	putCRC(raw)
}

// bodySize returns the number of bytes the records take once encoded.
func bodySize(pending []pendingRecord) int {
	n := 0
	for _, r := range pending {
		body := recordBodyLen(r)
		n += varintLen(body) + int(body)
	}
	return n
}

// recordBodyLen returns the size of a record without its length prefix.
func recordBodyLen(r pendingRecord) int32 {
	n := 1 + varlongLen(r.timestampDelta) + varintLen(r.offsetDelta)
	n += varintLen(byteLen(r.key)) + len(r.key)
	n += varintLen(byteLen(r.value)) + len(r.value)
	n += varintLen(int32(len(r.headers)))
	for _, h := range r.headers {
		n += varintLen(int32(len(h.Key))) + len(h.Key)
		n += varintLen(byteLen(h.Value)) + len(h.Value)
	}
	return int32(n)
}

// appendRecord appends a record to dst: its length, then its fields.
func appendRecord(dst []byte, r pendingRecord) []byte {
	dst = appendVarint(dst, recordBodyLen(r))
	dst = append(dst, 0) // The record's own attributes byte is unused.
	dst = appendVarlong(dst, r.timestampDelta)
	dst = appendVarint(dst, r.offsetDelta)
	dst = appendVarint(dst, byteLen(r.key))
	dst = append(dst, r.key...)
	dst = appendVarint(dst, byteLen(r.value))
	dst = append(dst, r.value...)
	dst = appendVarint(dst, int32(len(r.headers)))
	for _, h := range r.headers {
		dst = appendVarint(dst, int32(len(h.Key)))
		dst = append(dst, h.Key...)
		dst = appendVarint(dst, byteLen(h.Value))
		dst = append(dst, h.Value...)
	}
	return dst
}

// byteLen returns the length a byte array is encoded with: -1 for null, so
// that a null key or value stays distinct from an empty one.
func byteLen(b []byte) int32 {
	if b == nil {
		return -1
	}
	return int32(len(b))
}
