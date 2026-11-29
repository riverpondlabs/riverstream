package record

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"testing"
	"unsafe"

	"github.com/golang/snappy"
)

// golden is one record batch as the wire format spells it out: a single
// record with no key, the value "hi", offset 0 and timestamp 1000. The CRC
// (bytes 17 to 21) is zero here and filled in by goldenBatch.
const golden = "0000000000000000" + // base offset
	"0000003a" + // batch length: 49 bytes of header tail and 9 bytes of records
	"ffffffff" + // partition leader epoch
	"02" + // message format version
	"00000000" + // CRC
	"0000" + // attributes
	"00000000" + // last offset delta
	"00000000000003e8" + // first timestamp
	"00000000000003e8" + // max timestamp
	"ffffffffffffffff" + // producer id
	"ffff" + // producer epoch
	"ffffffff" + // base sequence
	"00000001" + // record count
	"100000000104686900" // one record: length 8, no deltas, null key, 2-byte value, no headers

// goldenBatch returns golden with its CRC computed the way the format
// defines it: over the bytes from the attributes to the end of the batch.
func goldenBatch(t *testing.T) []byte {
	t.Helper()
	raw, err := hex.DecodeString(golden)
	if err != nil {
		t.Fatalf("decode golden vector: %v", err)
	}
	sum := crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli))
	raw[17], raw[18], raw[19], raw[20] = byte(sum>>24), byte(sum>>16), byte(sum>>8), byte(sum)
	return raw
}

// fixCRC recomputes and stores the CRC of a batch that a test has edited.
func fixCRC(raw []byte) {
	sum := crc32.Checksum(raw[21:], crcTable)
	raw[17], raw[18], raw[19], raw[20] = byte(sum>>24), byte(sum>>16), byte(sum>>8), byte(sum)
}

// rawBatch wraps records in an uncompressed batch from a plain producer, with
// a valid CRC, so that a test can put malformed records behind a checksum
// that passes.
func rawBatch(records []byte, count, lastOffsetDelta int32) []byte {
	raw := make([]byte, HeaderLen, HeaderLen+len(records))
	raw[offMagic] = magic
	binary.BigEndian.PutUint32(raw[offBatchLength:], uint32(fixedBodyLen+len(records)))
	binary.BigEndian.PutUint32(raw[offLastOffsetDelta:], uint32(lastOffsetDelta))
	binary.BigEndian.PutUint32(raw[offRecordCount:], uint32(count))
	binary.BigEndian.PutUint64(raw[offProducerID:], math.MaxUint64)
	binary.BigEndian.PutUint16(raw[offProducerEpoch:], math.MaxUint16)
	binary.BigEndian.PutUint32(raw[offBaseSequence:], math.MaxUint32)
	raw = append(raw, records...)
	fixCRC(raw)
	return raw
}

// encodedRecord returns a record whose body is body: its varint length
// followed by the body itself.
func encodedRecord(body ...byte) []byte {
	out := appendVarint(nil, int32(len(body)))
	return append(out, body...)
}

// plainRecord is the body of a well-formed record: no attributes, a zero
// timestamp delta, the given offset delta, a null key, a null value and no
// headers.
func plainRecord(offsetDelta int32) []byte {
	body := []byte{0, 0}
	body = appendVarint(body, offsetDelta)
	body = appendVarint(body, -1)
	body = appendVarint(body, -1)
	return appendVarint(body, 0)
}

func mustBuild(t testing.TB, b *Builder, baseOffset, baseTimestamp int64) *Batch {
	t.Helper()
	batch, err := b.Build(baseOffset, baseTimestamp)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	return batch
}

// sample adds n records to b that exercise every field, including nulls and
// empty values, which must stay distinct. It returns the records as they
// will read back, relative to the batch.
func sample(b *Builder, n int) []Record {
	var want []Record
	for i := range n {
		var key, value []byte
		var headers []Header
		switch i % 4 {
		case 0: // key and value
			key, value = []byte(fmt.Sprintf("key-%d", i)), []byte(fmt.Sprintf("value-%d", i))
		case 1: // tombstone: a null value
			key = []byte(fmt.Sprintf("key-%d", i))
		case 2: // no key, and an empty value, which is not a tombstone
			value = []byte{}
		case 3: // no key, and two headers of which one has no value
			value = []byte("headered")
			headers = []Header{{Key: "a", Value: []byte("1")}, {Key: "b"}}
		}
		b.Add(int32(i), int64(i)*5, key, value, headers)
		want = append(want, Record{Offset: int64(i), Timestamp: int64(i) * 5, Key: key, Value: value, Headers: headers})
	}
	return want
}

var codecs = []Codec{None, Gzip, Snappy, LZ4, Zstd}

func TestBuildMatchesWireFormat(t *testing.T) {
	batch := mustBuild(t, NewBuilder().Add(0, 0, nil, []byte("hi"), nil), 0, 1000)
	if got, want := batch.Bytes(), goldenBatch(t); !bytes.Equal(got, want) {
		t.Fatalf("encoded batch differs from the wire format\ngot  %x\nwant %x", got, want)
	}
}

func TestBuildAndParseRoundTrip(t *testing.T) {
	const base, ts = 42, 1700000000000
	for _, codec := range codecs {
		t.Run(codec.String(), func(t *testing.T) {
			b := NewBuilder().SetCompression(codec)
			want := sample(b, 40)
			batch := mustBuild(t, b, base, ts)

			parsed, err := Parse(batch.Bytes())
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			assertSameBatch(t, parsed, batch)
			if parsed.Size() != len(batch.Bytes()) || !bytes.Equal(parsed.Bytes(), batch.Bytes()) {
				t.Error("the parsed batch does not return the bytes it was parsed from")
			}
			if parsed.LastOffset() != base+39 {
				t.Errorf("LastOffset = %d, want %d", parsed.LastOffset(), base+39)
			}

			got, err := parsed.Records()
			if err != nil {
				t.Fatalf("Records: %v", err)
			}
			for i := range want {
				want[i].Offset += base
				want[i].Timestamp += ts
			}
			assertRecords(t, got, want)
		})
	}
}

// assertSameBatch fails if two batches differ in any header field or in
// their bytes.
func assertSameBatch(t *testing.T, got, want *Batch) {
	t.Helper()
	switch {
	case got.BaseOffset() != want.BaseOffset(),
		got.PartitionLeaderEpoch() != want.PartitionLeaderEpoch(),
		got.Attributes() != want.Attributes(),
		got.LastOffsetDelta() != want.LastOffsetDelta(),
		got.FirstTimestamp() != want.FirstTimestamp(),
		got.MaxTimestamp() != want.MaxTimestamp(),
		got.ProducerID() != want.ProducerID(),
		got.ProducerEpoch() != want.ProducerEpoch(),
		got.BaseSequence() != want.BaseSequence():
		t.Fatalf("header fields differ\ngot  %+v\nwant %+v", *got, *want)
	case !bytes.Equal(got.Bytes(), want.Bytes()):
		t.Fatalf("bytes differ\ngot  %x\nwant %x", got.Bytes(), want.Bytes())
	}
}

func assertRecords(t *testing.T, got, want []Record) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Offset != want[i].Offset || got[i].Timestamp != want[i].Timestamp {
			t.Errorf("record %d: offset and timestamp %d/%d, want %d/%d", i, got[i].Offset, got[i].Timestamp, want[i].Offset, want[i].Timestamp)
		}
		assertBytes(t, fmt.Sprintf("record %d key", i), got[i].Key, want[i].Key)
		assertBytes(t, fmt.Sprintf("record %d value", i), got[i].Value, want[i].Value)
		if len(got[i].Headers) != len(want[i].Headers) {
			t.Errorf("record %d: got %d headers, want %d", i, len(got[i].Headers), len(want[i].Headers))
			continue
		}
		for j := range want[i].Headers {
			if got[i].Headers[j].Key != want[i].Headers[j].Key {
				t.Errorf("record %d header %d: key %q, want %q", i, j, got[i].Headers[j].Key, want[i].Headers[j].Key)
			}
			assertBytes(t, fmt.Sprintf("record %d header %d value", i, j), got[i].Headers[j].Value, want[i].Headers[j].Value)
		}
	}
}

// assertBytes compares two byte slices as the format sees them: nil is a
// null and an empty slice is an empty value, and they are not equal.
func assertBytes(t *testing.T, what string, got, want []byte) {
	t.Helper()
	if (got == nil) != (want == nil) || !bytes.Equal(got, want) {
		t.Errorf("%s = %v (null: %t), want %v (null: %t)", what, got, got == nil, want, want == nil)
	}
}

func TestBuildCarriesProducerAndTimestampType(t *testing.T) {
	batch := mustBuild(t,
		NewBuilder().SetProducer(7, 3, 99).SetTimestampType(LogAppendTime).Add(2, 50, nil, []byte("v"), nil),
		10, 500)
	if batch.ProducerID() != 7 || batch.ProducerEpoch() != 3 || batch.BaseSequence() != 99 {
		t.Errorf("producer = %d/%d/%d, want 7/3/99", batch.ProducerID(), batch.ProducerEpoch(), batch.BaseSequence())
	}
	if batch.Attributes().TimestampType() != LogAppendTime {
		t.Errorf("timestamp type = %v, want log append time", batch.Attributes().TimestampType())
	}
	parsed, err := Parse(batch.Bytes())
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	recs, err := parsed.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	// A log append time batch takes every record's timestamp from the
	// header, whatever deltas the records carry.
	if len(recs) != 1 || recs[0].Timestamp != 500 || recs[0].Offset != 12 {
		t.Errorf("log append time record = %+v, want offset 12 and timestamp 500", recs)
	}
}

func TestBuildWithoutRecordsFails(t *testing.T) {
	if _, err := NewBuilder().Build(0, 0); !errors.Is(err, ErrEmptyBatch) {
		t.Fatalf("err = %v, want ErrEmptyBatch", err)
	}
}

func TestBuildEmptiesTheBuilder(t *testing.T) {
	b := NewBuilder().Add(0, 0, nil, []byte("a"), nil)
	if _, err := b.Build(0, 0); err != nil {
		t.Fatalf("first Build: %v", err)
	}
	if _, err := b.Build(0, 0); !errors.Is(err, ErrEmptyBatch) {
		t.Fatalf("second Build: err = %v, want ErrEmptyBatch", err)
	}
}

func TestBuilderKeepsGapsBetweenOffsets(t *testing.T) {
	// Log compaction rebuilds a batch from records that keep their
	// original offsets, which leaves gaps between them.
	batch := mustBuild(t,
		NewBuilder().Add(0, 0, nil, []byte("a"), nil).Add(5, 1, nil, []byte("b"), nil).Add(9, 2, nil, []byte("c"), nil),
		100, 0)
	got, err := batch.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(got) != 3 || got[0].Offset != 100 || got[1].Offset != 105 || got[2].Offset != 109 {
		t.Errorf("offsets = %+v, want 100, 105 and 109", got)
	}
	if batch.LastOffset() != 109 {
		t.Errorf("LastOffset = %d, want 109", batch.LastOffset())
	}
}

func TestParseRejectsMalformedBatches(t *testing.T) {
	cases := map[string]func(b []byte) []byte{
		"empty":             func([]byte) []byte { return nil },
		"short header":      func(b []byte) []byte { return b[:56] },
		"truncated":         func(b []byte) []byte { return b[:60] },
		"trailing byte":     func(b []byte) []byte { return append(bytes.Clone(b), 0) },
		"zero batch length": func(b []byte) []byte { b = bytes.Clone(b); binary.BigEndian.PutUint32(b[offBatchLength:], 0); return b },
		"huge batch length": func(b []byte) []byte {
			b = bytes.Clone(b)
			binary.BigEndian.PutUint32(b[offBatchLength:], math.MaxInt32)
			return b
		},
		"old magic": func(b []byte) []byte { b = bytes.Clone(b); b[offMagic] = 1; fixCRC(b); return b },
		"new magic": func(b []byte) []byte { b = bytes.Clone(b); b[offMagic] = 3; fixCRC(b); return b },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(mutate(goldenBatch(t)))
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestParseReportsCRCMismatch(t *testing.T) {
	b := goldenBatch(t)
	b[offAttributes] ^= 0xff
	if _, err := Parse(b); !errors.Is(err, ErrCRCMismatch) {
		t.Fatalf("err = %v, want ErrCRCMismatch", err)
	}
}

func TestRecordsRejectsMalformedRecords(t *testing.T) {
	// count is what the header says of the records, which is true of them
	// all: what is wrong with each is wrong in the record itself.
	cases := map[string]struct {
		records []byte
		count   int32
		last    int32
	}{
		"negative length":         {appendVarint(nil, -1), 1, 0},
		"length past the end":     {append(appendVarint(nil, 8), 0, 0, 0), 1, 0},
		"length under run":        {append(appendVarint(nil, 5), plainRecord(0)...), 1, 0},
		"empty record":            {encodedRecord(), 1, 0},
		"truncated varint":        {[]byte{0x10, 0x80}, 1, 0},
		"negative header count":   {encodedRecord(0, 0, 0, 1, 1, 0x01), 1, 0},
		"impossible header count": {encodedRecord(0, 0, 0, 1, 1, 0x7e), 1, 0},
		"null header key":         {encodedRecord(0, 0, 0, 1, 1, 0x02, 0x01, 0x00), 1, 0},
		"header value past end":   {encodedRecord(0, 0, 0, 1, 1, 0x02, 0x02, 'k', 0x04), 1, 0},
		"record past last offset": {encodedRecord(0, 0, 0x02, 1, 1, 0), 1, 0},
		"last record not last":    {append(encodedRecord(plainRecord(0)...), encodedRecord(plainRecord(0)...)...), 2, 5},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			batch, err := Parse(rawBatch(tc.records, tc.count, tc.last))
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if _, err := batch.Records(); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestRecordsAcceptsRepeatedOffsets(t *testing.T) {
	// Offset deltas need not increase within a batch; only the last
	// record has to land on the batch's last offset.
	records := append(encodedRecord(plainRecord(0)...), encodedRecord(plainRecord(0)...)...)
	batch, err := Parse(rawBatch(records, 2, 0))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	got, err := batch.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(got) != 2 || got[0].Offset != 0 || got[1].Offset != 0 {
		t.Errorf("offsets = %+v, want two records at offset 0", got)
	}
}

func TestWithLogAppendTime(t *testing.T) {
	batch := mustBuild(t, NewBuilder().Add(0, 0, nil, []byte("a"), nil).Add(1, 50, nil, []byte("b"), nil), 3, 1000)
	before := bytes.Clone(batch.Bytes())

	stamped := batch.WithLogAppendTime(9000)
	if stamped.FirstTimestamp() != 9000 || stamped.MaxTimestamp() != 9000 || stamped.Attributes().TimestampType() != LogAppendTime {
		t.Errorf("after WithLogAppendTime: timestamps %d..%d, type %v", stamped.FirstTimestamp(), stamped.MaxTimestamp(), stamped.Attributes().TimestampType())
	}
	// The batch it was called on is as it was.
	if batch.Attributes().TimestampType() != CreateTime || !bytes.Equal(batch.Bytes(), before) {
		t.Error("WithLogAppendTime changed the batch it was called on")
	}
	recs, err := stamped.Records()
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records, want 2", len(recs))
	}
	for i, r := range recs {
		if r.Timestamp != 9000 || r.Offset != int64(3+i) {
			t.Errorf("record %d = offset %d timestamp %d, want offset %d and the log append time 9000", i, r.Offset, r.Timestamp, 3+i)
		}
	}

	// Stamping again with the same time returns the same batch.
	if again := stamped.WithLogAppendTime(9000); again != stamped {
		t.Error("stamping the same time twice made a new batch")
	}
}

func TestRecordsLimitRejectsDecompressionBomb(t *testing.T) {
	// Ten mebibybes of zeros compress to a few hundred bytes, but decode
	// to far more than a one mebibyte limit allows.
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(bytes.Repeat([]byte{0}, 10<<20)); err != nil {
		t.Fatalf("gzip: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}

	raw := make([]byte, HeaderLen, HeaderLen+buf.Len())
	raw[offMagic] = magic
	raw[offAttributes+1] = byte(Gzip)
	binary.BigEndian.PutUint32(raw[offBatchLength:], uint32(fixedBodyLen+buf.Len()))
	raw = append(raw, buf.Bytes()...)
	fixCRC(raw)

	batch, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if _, err := batch.RecordsLimit(1 << 20); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
}

func TestRecordsLimitChargesRecordOverhead(t *testing.T) {
	// A batch of the smallest records takes seven bytes per record on the
	// wire, but far more than that in memory.
	const n = 1000
	b := NewBuilder()
	for range n {
		b.Add(0, 0, nil, nil, nil)
	}
	batch := mustBuild(t, b, 0, 0)
	wire := n * minRecordSize
	if batch.Size() != HeaderLen+wire {
		t.Fatalf("batch of %d minimal records is %d bytes, want %d", n, batch.Size(), HeaderLen+wire)
	}
	if _, err := batch.RecordsLimit(wire); !errors.Is(err, ErrTooLarge) {
		t.Errorf("decoding within the wire size: err = %v, want ErrTooLarge", err)
	}
	if _, err := batch.RecordsLimit(wire + n*recordOverhead); err != nil {
		t.Errorf("decoding within wire size plus the record overhead: %v", err)
	}
}

func TestDecodeBudgetConstantsMatchStructSizes(t *testing.T) {
	if got, want := int(unsafe.Sizeof(Record{})), recordOverhead; got != want {
		t.Errorf("sizeof Record = %d, recordOverhead = %d", got, want)
	}
	if got, want := int(unsafe.Sizeof(Header{})), headerOverhead; got != want {
		t.Errorf("sizeof Header = %d, headerOverhead = %d", got, want)
	}
}

func TestSnappyXerialFramingIsDecoded(t *testing.T) {
	first := snappy.Encode(nil, []byte("hello "))
	second := snappy.Encode(nil, []byte("world"))
	stream := binary.BigEndian.AppendUint32([]byte(xerialMagic), 1)
	stream = binary.BigEndian.AppendUint32(stream, 1)
	for _, block := range [][]byte{first, second} {
		stream = binary.BigEndian.AppendUint32(stream, uint32(len(block)))
		stream = append(stream, block...)
	}

	got, err := snappyDecode(stream, 1<<20)
	if err != nil {
		t.Fatalf("snappyDecode: %v", err)
	}
	if string(got) != "hello world" {
		t.Errorf("decoded %q, want %q", got, "hello world")
	}
}

func TestSnappyXerialChunkLengthIsChecked(t *testing.T) {
	stream := binary.BigEndian.AppendUint32([]byte(xerialMagic), 1)
	stream = binary.BigEndian.AppendUint32(stream, 1)
	stream = binary.BigEndian.AppendUint32(stream, 100)
	stream = append(stream, 1, 2, 3)

	if _, err := snappyDecode(stream, 1<<20); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestControlBatchHasNoRecords(t *testing.T) {
	raw := rawBatch(nil, 0, -1)
	raw[offAttributes+1] = byte(controlBit)
	fixCRC(raw)
	batch, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if !batch.Attributes().Control() || batch.LastOffset() != batch.BaseOffset()-1 {
		t.Errorf("control batch: Control = %t, LastOffset = %d, want true and one below the base offset", batch.Attributes().Control(), batch.LastOffset())
	}
	recs, err := batch.Records()
	if err != nil || len(recs) != 0 {
		t.Errorf("Records of an empty control batch = %d records, err %v; want none and no error", len(recs), err)
	}
}

func TestCloneSharesNoMemory(t *testing.T) {
	original := goldenBatch(t)
	batch, err := Parse(original)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	clone := batch.Clone()
	if !bytes.Equal(clone.Bytes(), original) || &clone.Bytes()[0] == &original[0] {
		t.Fatal("Clone copied the bytes onto the same memory")
	}
	clone.Bytes()[0] ^= 0xff
	if !bytes.Equal(batch.Bytes(), original) {
		t.Error("changing the clone changed the original")
	}
}

func TestAppendTo(t *testing.T) {
	batch := mustBuild(t, NewBuilder().Add(0, 0, nil, []byte("hi"), nil), 0, 1000)
	got, err := batch.AppendTo([]byte{0xff})
	if err != nil {
		t.Fatalf("AppendTo: %v", err)
	}
	if want := append([]byte{0xff}, batch.Bytes()...); !bytes.Equal(got, want) {
		t.Errorf("AppendTo = %x, want %x", got, want)
	}
}

func TestUnknownCodecIsNotValid(t *testing.T) {
	for _, c := range codecs {
		if !c.Valid() {
			t.Errorf("Codec(%d).Valid() = false", c)
		}
	}
	for _, c := range []Codec{-1, 5, 127} {
		if c.Valid() {
			t.Errorf("Codec(%d).Valid() = true", c)
		}
	}
	// An unknown codec leaves a batch uncompressed rather than failing
	// the build.
	batch := mustBuild(t, NewBuilder().SetCompression(5).Add(0, 0, nil, []byte("a"), nil), 0, 0)
	if batch.Attributes().Codec() != None {
		t.Errorf("codec = %v, want none", batch.Attributes().Codec())
	}
}

func TestReservedAttributesAreReported(t *testing.T) {
	if Attributes(controlBit | transactionalBit).Reserved() {
		t.Error("the transactional and control bits are known, not reserved")
	}
	if !(Attributes(0x40)).Reserved() || !(Attributes(-1)).Reserved() {
		t.Error("bits 6 and up are reserved")
	}
}

// TestKeyOffsets has KeyOffsets tell of each record's offset and key, and
// step over what it does not need: a record's value and headers are not
// materialized, so that a caller indexing a log's keys holds the keys alone.
func TestKeyOffsets(t *testing.T) {
	b := NewBuilder()
	b.Add(0, 0, []byte("k0"), []byte("value-0"), []Header{{Key: "h", Value: []byte("v")}})
	b.Add(1, 1, []byte("k1"), nil, nil)
	b.Add(2, 2, nil, []byte("value-2"), nil)
	batch, err := b.Build(42, 1000)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	keys, err := batch.KeyOffsets(1 << 20)
	if err != nil {
		t.Fatalf("KeyOffsets: %v", err)
	}
	if len(keys) != 3 {
		t.Fatalf("KeyOffsets returned %d records, want 3", len(keys))
	}
	for i, want := range []struct {
		offset int64
		key    string
	}{{42, "k0"}, {43, "k1"}, {44, ""}} {
		if keys[i].Offset != want.offset {
			t.Errorf("record %d is at %d, want %d", i, keys[i].Offset, want.offset)
		}
		got := ""
		if keys[i].Key != nil {
			got = string(keys[i].Key)
		}
		if got != want.key {
			t.Errorf("record %d has key %q, want %q", i, got, want.key)
		}
	}

	// A budget too small for the batch is refused, as Records is.
	if _, err := batch.KeyOffsets(1); !errors.Is(err, ErrTooLarge) {
		t.Errorf("KeyOffsets with a budget of one byte = %v, want ErrTooLarge", err)
	}
}
