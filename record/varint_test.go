package record

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestVarintRoundTrip(t *testing.T) {
	values := []int32{
		0, 1, -1, 2, -2, 63, 64, -64, -65, 127, 128, -128,
		300, -300, 16383, 16384, 1 << 20, -(1 << 20),
		math.MaxInt32, math.MaxInt32 - 1, math.MinInt32, math.MinInt32 + 1,
	}
	for _, v := range values {
		b := appendVarint(nil, v)
		if len(b) != varintLen(v) {
			t.Errorf("varint %d takes %d bytes, varintLen says %d", v, len(b), varintLen(v))
		}
		got, n, err := readVarint(append(b, 0xff))
		if err != nil || got != v || n != len(b) {
			t.Errorf("readVarint(%x) = %d, %d, %v; want %d, %d, nil", b, got, n, err, v, len(b))
		}
	}
}

func TestVarlongRoundTrip(t *testing.T) {
	values := []int64{
		0, 1, -1, 63, 64, -65, 1 << 20, -(1 << 20), 1 << 34, -(1 << 34),
		math.MaxInt64, math.MaxInt64 - 1, math.MinInt64, math.MinInt64 + 1, 1 << 62, -(1 << 62),
	}
	for _, v := range values {
		b := appendVarlong(nil, v)
		if len(b) != varlongLen(v) {
			t.Errorf("varlong %d takes %d bytes, varlongLen says %d", v, len(b), varlongLen(v))
		}
		got, n, err := readVarlong(append(b, 0xff))
		if err != nil || got != v || n != len(b) {
			t.Errorf("readVarlong(%x) = %d, %d, %v; want %d, %d, nil", b, got, n, err, v, len(b))
		}
	}
}

func TestKnownVarintEncodings(t *testing.T) {
	cases := []struct {
		value int32
		bytes []byte
	}{
		{0, []byte{0x00}},
		{-1, []byte{0x01}},
		{1, []byte{0x02}},
		{-2, []byte{0x03}},
		{300, []byte{0xd8, 0x04}},
		{math.MaxInt32, []byte{0xfe, 0xff, 0xff, 0xff, 0x0f}},
		{math.MinInt32, []byte{0xff, 0xff, 0xff, 0xff, 0x0f}},
	}
	for _, c := range cases {
		if got := appendVarint(nil, c.value); !bytes.Equal(got, c.bytes) {
			t.Errorf("appendVarint(%d) = %x, want %x", c.value, got, c.bytes)
		}
		if got, _, err := readVarint(c.bytes); err != nil || got != c.value {
			t.Errorf("readVarint(%x) = %d, %v; want %d, nil", c.bytes, got, err, c.value)
		}
	}
}

func TestKnownVarlongEncodings(t *testing.T) {
	cases := []struct {
		value int64
		bytes []byte
	}{
		{-1, []byte{0x01}},
		{math.MaxInt64, []byte{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}},
		{math.MinInt64, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}},
	}
	for _, c := range cases {
		if got := appendVarlong(nil, c.value); !bytes.Equal(got, c.bytes) {
			t.Errorf("appendVarlong(%d) = %x, want %x", c.value, got, c.bytes)
		}
		if got, _, err := readVarlong(c.bytes); err != nil || got != c.value {
			t.Errorf("readVarlong(%x) = %d, %v; want %d, nil", c.bytes, got, err, c.value)
		}
	}
}

func TestReadVarintRejectsMalformedInput(t *testing.T) {
	// tooLong returns only continuation bytes, an encoding that never
	// ends and so is too long for any type.
	tooLong := func(n int) []byte { return bytes.Repeat([]byte{0x80}, n) }
	asVarint := func(b []byte) (int32, int, error) {
		v, n, err := readVarlong(b)
		return int32(v), n, err
	}
	cases := map[string]struct {
		bytes []byte
		read  func([]byte) (int32, int, error)
	}{
		"empty varint":        {nil, readVarint},
		"empty varlong":       {nil, asVarint},
		"truncated varint":    {[]byte{0x80}, readVarint},
		"truncated varlong":   {[]byte{0x80, 0x80}, asVarint},
		"varint of 6 bytes":   {tooLong(6), readVarint},
		"varlong of 11 bytes": {tooLong(11), asVarint},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if _, _, err := tc.read(tc.bytes); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestReadVarintAcceptsLongestEncoding(t *testing.T) {
	// Five bytes is the most an int32 can take, and ten an int64.
	if got, n, err := readVarint([]byte{0x80, 0x80, 0x80, 0x80, 0x00}); err != nil || got != 0 || n != 5 {
		t.Errorf("five-byte varint = %d, %d, %v; want 0, 5, nil", got, n, err)
	}
	if got, n, err := readVarlong([]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00}); err != nil || got != 0 || n != 10 {
		t.Errorf("ten-byte varlong = %d, %d, %v; want 0, 10, nil", got, n, err)
	}
}

func TestUvarintLenMatchesAppend(t *testing.T) {
	for _, u := range []uint64{0, 1, 127, 128, 16383, 16384, 1 << 28, 1 << 35, 1 << 42, 1 << 49, 1 << 56, math.MaxUint64} {
		if got, want := uvarintLen(u), len(appendUvarint(nil, u)); got != want {
			t.Errorf("uvarintLen(%d) = %d, want %d", u, got, want)
		}
	}
}

// TestRecordEncodingMatchesKmsg checks the record encoding against kmsg, the
// codec the Kafka protocol adapter uses, which is generated from Kafka's own
// protocol descriptions.
func TestRecordEncodingMatchesKmsg(t *testing.T) {
	cases := []struct {
		name    string
		ts      int64
		off     int32
		key     []byte
		value   []byte
		headers []Header
	}{
		{name: "nulls", off: 3, ts: -25, key: nil, value: nil},
		{name: "empty value", off: 0, ts: 0, key: []byte("k"), value: []byte{}},
		{name: "bytes", off: 70, ts: 1 << 30, key: []byte("key"), value: []byte("value")},
		{name: "headers", off: 1, ts: 5, key: nil, value: []byte("v"), headers: []Header{{Key: "a", Value: []byte("1")}, {Key: "b", Value: nil}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mine := mustBuild(t, NewBuilder().Add(tc.off, tc.ts, tc.key, tc.value, tc.headers), 10, 1000)

			var headers []kmsg.Header
			for _, h := range tc.headers {
				headers = append(headers, kmsg.Header{Key: h.Key, Value: h.Value})
			}
			theirs := kmsg.Record{TimestampDelta64: tc.ts, OffsetDelta: tc.off, Key: tc.key, Value: tc.value, Headers: headers}
			// kmsg writes the length from its Length field. A length
			// of zero is one byte, so it can be stripped to measure
			// the body.
			body := theirs.AppendTo(nil)[1:]
			theirs.Length = int32(len(body))
			if want := theirs.AppendTo(nil); !bytes.Equal(mine.Bytes()[HeaderLen:], want) {
				t.Fatalf("our record differs from kmsg's\ngot  %x\nwant %x", mine.Bytes()[HeaderLen:], want)
			}

			var decoded kmsg.Record
			if err := decoded.ReadFrom(mine.Bytes()[HeaderLen:]); err != nil {
				t.Fatalf("kmsg cannot read our record: %v", err)
			}
			if decoded.OffsetDelta != tc.off || decoded.TimestampDelta64 != tc.ts || !bytes.Equal(decoded.Key, tc.key) || !bytes.Equal(decoded.Value, tc.value) {
				t.Errorf("kmsg read offset %d, timestamp %d, key %q, value %q", decoded.OffsetDelta, decoded.TimestampDelta64, decoded.Key, decoded.Value)
			}
			if len(decoded.Headers) != len(tc.headers) {
				t.Fatalf("kmsg read %d headers, want %d", len(decoded.Headers), len(tc.headers))
			}
			for i, h := range tc.headers {
				if decoded.Headers[i].Key != h.Key || !bytes.Equal(decoded.Headers[i].Value, h.Value) {
					t.Errorf("kmsg read header %d as %q = %q, want %q = %q", i, decoded.Headers[i].Key, decoded.Headers[i].Value, h.Key, h.Value)
				}
			}
		})
	}
}

// TestBatchEncodingMatchesKmsg checks the batch against kmsg's, as the record
// is: kmsg reads the header we write, and we read the header it writes.
//
// This is the one check a batch of our own making alone cannot make. Our
// reader and our writer agree on whatever header they share, and did for a
// while on one a record count short of Kafka's: only a reader written from
// Kafka's own description of the format shows the header for what it is.
func TestBatchEncodingMatchesKmsg(t *testing.T) {
	const base, ts = 42, 1700000000000
	key, values := []byte("k"), [][]byte{[]byte("v1"), {}}
	mine := mustBuild(t, NewBuilder().
		Add(0, 0, key, values[0], nil).
		Add(1, 5, key, values[1], []Header{{Key: "h", Value: []byte("1")}}), base, ts)

	// kmsg reads ours, header and all.
	var theirs kmsg.RecordBatch
	if err := theirs.ReadFrom(mine.Bytes()); err != nil {
		t.Fatalf("kmsg cannot read our batch: %v", err)
	}
	if theirs.FirstOffset != base || theirs.PartitionLeaderEpoch != -1 || theirs.Magic != 2 || theirs.Attributes != 0 {
		t.Errorf("kmsg read the batch at offset %d, epoch %d, magic %d, attributes %d", theirs.FirstOffset, theirs.PartitionLeaderEpoch, theirs.Magic, theirs.Attributes)
	}
	if theirs.LastOffsetDelta != 1 || theirs.FirstTimestamp != ts || theirs.MaxTimestamp != ts+5 || theirs.NumRecords != 2 {
		t.Errorf("kmsg read the last offset delta %d, timestamps %d to %d and %d records", theirs.LastOffsetDelta, theirs.FirstTimestamp, theirs.MaxTimestamp, theirs.NumRecords)
	}
	if theirs.ProducerID != -1 || theirs.ProducerEpoch != -1 || theirs.FirstSequence != -1 {
		t.Errorf("kmsg read producer %d, epoch %d, sequence %d; want none", theirs.ProducerID, theirs.ProducerEpoch, theirs.FirstSequence)
	}
	if int(theirs.Length) != len(mine.Bytes())-offBatchLength-4 || !bytes.Equal(theirs.Records, mine.Bytes()[HeaderLen:]) {
		t.Errorf("kmsg read a length of %d over %d bytes of records", theirs.Length, len(theirs.Records))
	}
	if stored := int32(binary.BigEndian.Uint32(mine.Bytes()[offCRC:])); theirs.CRC != stored {
		t.Errorf("kmsg read the checksum %#x, where the header has %#x", theirs.CRC, stored)
	}

	// And we read kmsg's of the same records: it is the same bytes.
	var records []byte
	for i, value := range values {
		r := kmsg.Record{OffsetDelta: int32(i), TimestampDelta64: int64(i) * 5, Key: key, Value: value}
		if i == 1 {
			r.Headers = []kmsg.Header{{Key: "h", Value: []byte("1")}}
		}
		// kmsg writes the length from its Length field. A length of
		// zero is one byte, so it can be stripped to measure the body.
		body := r.AppendTo(nil)[1:]
		r.Length = int32(len(body))
		records = append(records, r.AppendTo(nil)...)
	}
	theirs = kmsg.RecordBatch{
		FirstOffset:          base,
		PartitionLeaderEpoch: -1,
		Length:               int32(fixedBodyLen + len(records)),
		Magic:                2,
		LastOffsetDelta:      1,
		FirstTimestamp:       ts,
		MaxTimestamp:         ts + 5,
		ProducerID:           -1,
		ProducerEpoch:        -1,
		FirstSequence:        -1,
		NumRecords:           2,
		Records:              records,
	}
	raw := theirs.AppendTo(nil)
	// kmsg writes the checksum from its field, which it leaves to the
	// caller, as we do when we build.
	sum := crc32.Checksum(raw[offAttributes:], crcTable)
	binary.BigEndian.PutUint32(raw[offCRC:], sum)
	if !bytes.Equal(raw, mine.Bytes()) {
		t.Fatalf("kmsg's batch differs from ours\ngot  %x\nwant %x", raw, mine.Bytes())
	}
	parsed, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse of kmsg's batch: %v", err)
	}
	got, err := parsed.Records()
	if err != nil {
		t.Fatalf("Records of kmsg's batch: %v", err)
	}
	want := []Record{
		{Offset: base, Timestamp: ts, Key: key, Value: values[0]},
		{Offset: base + 1, Timestamp: ts + 5, Key: key, Value: values[1], Headers: []Header{{Key: "h", Value: []byte("1")}}},
	}
	if len(got) != len(want) {
		t.Fatalf("%d records, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Offset != want[i].Offset || got[i].Timestamp != want[i].Timestamp || !bytes.Equal(got[i].Key, want[i].Key) || !bytes.Equal(got[i].Value, want[i].Value) || len(got[i].Headers) != len(want[i].Headers) {
			t.Errorf("record %d is %+v, want %+v", i, got[i], want[i])
		}
	}
}
