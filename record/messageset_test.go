package record

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/golang/snappy"
)

// goldenMessageSet is one message set entry as the second format spells it
// out: a message at offset 7 with a null key, the value "hi" and timestamp
// 1000. The CRC (bytes 12 to 16) is zero here and filled in by
// goldenMessageSets.
const goldenMessageSet = "0000000000000007" + // offset
	"00000018" + // message size: 24 bytes after it
	"00000000" + // CRC
	"01" + // message format version
	"00" + // attributes
	"00000000000003e8" + // timestamp
	"ffffffff" + // key length: null
	"00000002" + // value length
	"6869" // "hi"

// fixMessageCRCs recomputes and stores the checksum of every message of a
// message set that a test has written, the way the format defines it: over
// the bytes after the checksum's field.
func fixMessageCRCs(set []byte) {
	for pos := 0; pos+messageSetLen <= len(set); {
		size := int(binary.BigEndian.Uint32(set[pos+8:]))
		// A test's bytes that no entry fits in keep them: the parse rejects
		// them on its own.
		if size < 4 || pos+messageSetLen+size > len(set) {
			return
		}
		message := set[pos+messageSetLen : pos+messageSetLen+size]
		sum := crc32.Checksum(message[4:], crcTableIEEE)
		message[0], message[1], message[2], message[3] = byte(sum>>24), byte(sum>>16), byte(sum>>8), byte(sum)
		pos += messageSetLen + size
	}
}

// messageSetMessage returns one entry of a message set, with its checksum
// computed: the offset and the size fields, then the message itself.
func messageSetMessage(offset int64, magic, attributes byte, timestamp int64, key, value []byte) []byte {
	keyLen, valueLen := int32(-1), int32(-1)
	if key != nil {
		keyLen = int32(len(key))
	}
	if value != nil {
		valueLen = int32(len(value))
	}
	message := []byte{0, 0, 0, 0, magic, attributes}
	if magic == 1 {
		message = binary.BigEndian.AppendUint64(message, uint64(timestamp))
	}
	message = binary.BigEndian.AppendUint32(message, uint32(keyLen))
	message = append(message, key...)
	message = binary.BigEndian.AppendUint32(message, uint32(valueLen))
	message = append(message, value...)

	set := binary.BigEndian.AppendUint64(nil, uint64(offset))
	set = binary.BigEndian.AppendUint32(set, uint32(len(message)))
	set = append(set, message...)
	fixMessageCRCs(set)
	return set
}

// compressedMessage returns one entry of a message set whose value is the
// message set codec compressed, as a producer that compresses writes it.
func compressedMessage(offset int64, magic byte, timestamp int64, codec Codec, inner []byte) []byte {
	payload, err := compress(nil, codec, inner)
	if err != nil {
		panic(err)
	}
	return messageSetMessage(offset, magic, byte(codec), timestamp, nil, payload)
}

// xerialFrame wraps snappy blocks the way the old Java client framed them.
func xerialFrame(blocks ...[]byte) []byte {
	out := []byte("\x82SNAPPY\x00")
	out = binary.BigEndian.AppendUint32(out, 1)
	out = binary.BigEndian.AppendUint32(out, 1)
	for _, block := range blocks {
		out = binary.BigEndian.AppendUint32(out, uint32(len(block)))
		out = append(out, block...)
	}
	return out
}

// TestParseMessageSetGolden parses a message set entry written out byte for
// byte, as the second format spells it.
func TestParseMessageSetGolden(t *testing.T) {
	raw, err := hex.DecodeString(goldenMessageSet)
	if err != nil {
		t.Fatalf("decode golden vector: %v", err)
	}
	fixMessageCRCs(raw)
	batches, err := ParseMessageSets(raw)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(batches) != 1 {
		t.Fatalf("%d batches, where there is one", len(batches))
	}
	records, err := batches[0].Records()
	if err != nil {
		t.Fatalf("records: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("%d records, where there is one", len(records))
	}
	if records[0].Offset != 0 || !bytes.Equal(records[0].Value, []byte("hi")) || records[0].Key != nil {
		t.Errorf("the record is %+v", records[0])
	}
	if records[0].Timestamp != 1000 {
		t.Errorf("the record's timestamp is %d, where it is 1000", records[0].Timestamp)
	}
	if got := batches[0].FirstTimestamp(); got != 1000 {
		t.Errorf("the batch's first timestamp is %d, where it is 1000", got)
	}
}

// TestParseMessageSetOfFirstFormat parses a message set of the first format,
// whose messages carry no timestamp and so come out with none.
func TestParseMessageSetOfFirstFormat(t *testing.T) {
	set := append(messageSetMessage(0, 0, 0, 0, []byte("k"), []byte("v")),
		messageSetMessage(1, 0, 0, 0, nil, nil)...)
	batches, err := ParseMessageSets(set)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(batches) != 2 {
		t.Fatalf("%d batches, where there are two", len(batches))
	}
	for i, batch := range batches {
		records, err := batch.Records()
		if err != nil {
			t.Fatalf("batch %d: records: %v", i, err)
		}
		if len(records) != 1 {
			t.Fatalf("batch %d holds %d records, where it holds one", i, len(records))
		}
		if records[0].Timestamp != -1 || batch.FirstTimestamp() != -1 || batch.MaxTimestamp() != -1 {
			t.Errorf("batch %d has the timestamp %d, where the first format has none", i, records[0].Timestamp)
		}
		if records[0].Offset != 0 {
			t.Errorf("batch %d's record is at offset %d, where a produced batch starts at 0", i, records[0].Offset)
		}
	}
	first, err := batches[0].Records()
	if err != nil {
		t.Fatalf("batch 0: records: %v", err)
	}
	if key := first[0].Key; !bytes.Equal(key, []byte("k")) {
		t.Errorf("the first record's key is %q", key)
	}
	second, err := batches[1].Records()
	if err != nil {
		t.Fatalf("batch 1: records: %v", err)
	}
	if value := second[0].Value; value != nil {
		t.Errorf("the second record's value is %q, where it is null", value)
	}
}

// TestParseMessageSetCompressed parses a compressed message of each format:
// its records are the message set it compresses, in order, with the codec
// kept and the offsets renumbered from zero.
func TestParseMessageSetCompressed(t *testing.T) {
	inner := append(messageSetMessage(0, 1, 0, 100, []byte("a"), []byte("1")),
		messageSetMessage(1, 1, 0, 150, []byte("b"), []byte("2"))...)
	for _, codec := range []Codec{Gzip, Snappy, LZ4} {
		set := compressedMessage(0, 1, 0, codec, inner)
		batches, err := ParseMessageSets(set)
		if err != nil {
			t.Fatalf("%s: parse: %v", codec, err)
		}
		if len(batches) != 1 {
			t.Fatalf("%s: %d batches, where there is one", codec, len(batches))
		}
		if got := batches[0].Attributes().Codec(); got != codec {
			t.Errorf("%s: the batch is kept as %s", codec, got)
		}
		records, err := batches[0].Records()
		if err != nil {
			t.Fatalf("%s: records: %v", codec, err)
		}
		if len(records) != 2 {
			t.Fatalf("%s: %d records, where there are two", codec, len(records))
		}
		if records[0].Offset != 0 || records[1].Offset != 1 {
			t.Errorf("%s: the records sit at %d and %d, where a produced batch starts at 0", codec, records[0].Offset, records[1].Offset)
		}
		if records[0].Timestamp != 100 || records[1].Timestamp != 150 {
			t.Errorf("%s: the records' timestamps are %d and %d, where they are 100 and 150", codec, records[0].Timestamp, records[1].Timestamp)
		}
		if !bytes.Equal(records[0].Key, []byte("a")) || !bytes.Equal(records[1].Key, []byte("b")) {
			t.Errorf("%s: the records' keys are %q and %q", codec, records[0].Key, records[1].Key)
		}
	}
}

// TestParseMessageSetSnappyXerial parses a compressed message whose value is
// framed the way the old Java client framed snappy, in blocks.
func TestParseMessageSetSnappyXerial(t *testing.T) {
	inner := messageSetMessage(0, 1, 0, 5, nil, []byte("xerial payload"))
	block := snappy.Encode(nil, inner)
	set := messageSetMessage(0, 1, byte(Snappy), 0, nil, xerialFrame(block))
	batches, err := ParseMessageSets(set)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got := batches[0].Attributes().Codec(); got != Snappy {
		t.Errorf("the batch is kept as %s, where it was sent as snappy", got)
	}
	records, err := batches[0].Records()
	if err != nil {
		t.Fatalf("records: %v", err)
	}
	if len(records) != 1 || !bytes.Equal(records[0].Value, []byte("xerial payload")) || records[0].Timestamp != 5 {
		t.Errorf("the record is %+v", records[0])
	}
}

func TestParseMessageSetCorrupt(t *testing.T) {
	good := messageSetMessage(0, 1, 0, 0, nil, []byte("hi"))
	tests := map[string][]byte{
		"truncated entry":  good[:messageSetLen-1],
		"negative size":    append(binary.BigEndian.AppendUint64(nil, 0), 0xff, 0xff, 0xff, 0xff),
		"size past end":    append(binary.BigEndian.AppendUint64(nil, 0), 0, 0, 1, 0),
		"truncated crc":    {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0},
		"no message":       make([]byte, messageSetLen),
		"message version":  messageSetMessage(0, 2, 0, 0, nil, []byte("hi")),
		"short second":     append(messageSetMessage(0, 1, 0, 0, nil, []byte("hi")), messageSetMessage(1, 1, 0, 0, nil, []byte("x"))[:messageSetLen-3]...),
		"field past end":   append(append([]byte{}, good[:30]...), 0, 0, 0, 3),
		"extra bytes":      append(append([]byte{}, good...), 0, 0),
		"nested codec":     compressedMessage(0, 1, 0, Gzip, compressedMessage(0, 1, 0, Gzip, messageSetMessage(0, 1, 0, 0, nil, []byte("deep")))),
		"empty compressed": compressedMessage(0, 1, 0, Gzip, nil),
	}
	for name, set := range tests {
		fixMessageCRCs(set)
		if _, err := ParseMessageSets(set); err == nil {
			t.Errorf("%s: parsed, where it is corrupt", name)
		}
	}
}

// TestParseMessageSetCRCMismatch tells a message whose checksum does not
// match its bytes from one that is corrupt in another way.
func TestParseMessageSetCRCMismatch(t *testing.T) {
	set := messageSetMessage(0, 1, 0, 0, nil, []byte("hi"))
	set[12] ^= 0xff
	_, err := ParseMessageSets(set)
	if !errors.Is(err, ErrCRCMismatch) {
		t.Errorf("the error is %v, where the checksum does not match", err)
	}
}

// TestAppendMessageSetsRoundTrip writes batches as a message set of the
// second format and parses them back, where the records come out as they
// went in, with their log offsets and without their headers.
func TestAppendMessageSetsRoundTrip(t *testing.T) {
	builder := NewBuilder().SetCompression(Gzip)
	builder.Add(0, 0, []byte("k"), []byte("v"), []Header{{Key: "gone", Value: []byte("1")}})
	builder.Add(1, 50, nil, nil, nil)
	batch, err := builder.Build(42, 1000)
	if err != nil {
		t.Fatalf("build: %v", err)
	}

	set, err := AppendMessageSets(nil, []*Batch{batch}, 1)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	// Each message carries the offset its record sits at in the log, which
	// the set spells out itself.
	if got := binary.BigEndian.Uint64(set[0:8]); got != 42 {
		t.Errorf("the first message sits at offset %d, where the record is at 42", got)
	}
	if got := binary.BigEndian.Uint64(set[36:44]); got != 43 {
		t.Errorf("the second message sits at offset %d, where the record is at 43", got)
	}
	batches, err := ParseMessageSets(set)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(batches) != 2 {
		t.Fatalf("%d batches, where there are two", len(batches))
	}
	records, err := batches[0].Records()
	if err != nil {
		t.Fatalf("records: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("%d records, where there is one", len(records))
	}
	if records[0].Timestamp != 1000 || !bytes.Equal(records[0].Key, []byte("k")) || !bytes.Equal(records[0].Value, []byte("v")) {
		t.Errorf("the first record is %+v", records[0])
	}
	if len(records[0].Headers) != 0 {
		t.Errorf("the record has %d headers, where the format has none", len(records[0].Headers))
	}
	records, err = batches[1].Records()
	if err != nil {
		t.Fatalf("records: %v", err)
	}
	if records[0].Timestamp != 1050 || records[0].Key != nil || records[0].Value != nil {
		t.Errorf("the second record is %+v", records[0])
	}
}

// TestAppendMessageSetsOfFirstFormat writes a message set of the first
// format, whose messages carry no timestamp and are shorter by its eight
// bytes.
func TestAppendMessageSetsOfFirstFormat(t *testing.T) {
	builder := NewBuilder()
	builder.Add(0, 0, nil, []byte("v"), nil)
	batch, err := builder.Build(0, 12345)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	set, err := AppendMessageSets(nil, []*Batch{batch}, 0)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	batches, err := ParseMessageSets(set)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	records, err := batches[0].Records()
	if err != nil {
		t.Fatalf("records: %v", err)
	}
	if records[0].Timestamp != -1 {
		t.Errorf("the record has the timestamp %d, where the first format has none", records[0].Timestamp)
	}
	if withTimestamp := len(set) + 8; withTimestamp != len(messageSetMessage(0, 1, 0, 0, nil, []byte("v"))) {
		t.Errorf("a message of the first format is %d bytes, where the second is %d", len(set), withTimestamp)
	}
}

// TestAppendMessageSetsLogAppendTime writes the records of a batch the log
// appended as messages that say the log set their timestamps, and carries
// the append time as each one's.
func TestAppendMessageSetsLogAppendTime(t *testing.T) {
	builder := NewBuilder().SetTimestampType(LogAppendTime)
	builder.Add(0, 0, nil, []byte("v"), nil)
	batch, err := builder.Build(9, 5000)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	set, err := AppendMessageSets(nil, []*Batch{batch}, 1)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	batches, err := ParseMessageSets(set)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	records, err := batches[0].Records()
	if err != nil {
		t.Fatalf("records: %v", err)
	}
	if got := binary.BigEndian.Uint64(set[0:8]); got != 9 {
		t.Errorf("the message sits at offset %d, where the log appended the batch at 9", got)
	}
	if records[0].Timestamp != 5000 {
		t.Errorf("the record has the timestamp %d, where the log appended it at 5000", records[0].Timestamp)
	}
}

// TestAppendMessageSetsSkipsControl leaves a control batch out: it marks a
// position in the log, and no message carries it.
func TestAppendMessageSetsSkipsControl(t *testing.T) {
	raw := rawBatch(nil, 0, -1)
	raw[offAttributes] |= 0x20
	fixCRC(raw)
	batch, err := Parse(raw)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	set, err := AppendMessageSets(nil, []*Batch{batch}, 1)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if len(set) != 0 {
		t.Errorf("%d bytes written, where a control batch is left out", len(set))
	}
}

// TestAppendMessageSetsBadMagic fails for a format there is not.
func TestAppendMessageSetsBadMagic(t *testing.T) {
	builder := NewBuilder()
	builder.Add(0, 0, nil, []byte("v"), nil)
	batch, err := builder.Build(0, 0)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if _, err := AppendMessageSets(nil, []*Batch{batch}, 2); err == nil {
		t.Error("appended a message set of version 2, which no client reads")
	}
}
