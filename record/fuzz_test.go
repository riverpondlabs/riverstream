package record

import (
	"bytes"
	"encoding/hex"
	"errors"
	"testing"
)

// FuzzParse feeds arbitrary bytes to the parser and checks what it accepts.
func FuzzParse(f *testing.F) {
	raw, err := hex.DecodeString(golden)
	if err != nil {
		f.Fatalf("decode golden vector: %v", err)
	}
	f.Add([]byte{}, 0)
	f.Add(raw, 1<<20)
	f.Add(mustBuild(f, NewBuilder().Add(0, 0, nil, []byte("hi"), nil), 0, 1000).Bytes(), 1<<20)
	for _, codec := range codecs {
		b := NewBuilder().SetCompression(codec)
		sample(b, 8)
		f.Add(mustBuild(f, b, 0, 0).Bytes(), 1<<20)
	}

	f.Fuzz(func(t *testing.T, data []byte, limit int) {
		batch, err := Parse(data)
		if err != nil {
			return
		}
		// A batch that parses is returned byte for byte.
		if !bytes.Equal(batch.Bytes(), data) {
			t.Fatal("the parsed batch does not return its bytes")
		}
		records, err := batch.RecordsLimit(limit % (1 << 28))
		if errors.Is(err, ErrTooLarge) || errors.Is(err, ErrCorrupt) {
			return
		}
		if err != nil {
			t.Fatalf("Records: %v", err)
		}
		for i, r := range records {
			if r.Offset < batch.BaseOffset() {
				t.Fatalf("record %d is at offset %d, before the batch that starts at %d", i, r.Offset, batch.BaseOffset())
			}
		}
		// Rebuilding the records yields a batch that decodes to the
		// same records again.
		rebuilt := NewBuilder().
			SetCompression(batch.Attributes().Codec()).
			SetTimestampType(batch.Attributes().TimestampType()).
			SetProducer(batch.ProducerID(), batch.ProducerEpoch(), batch.BaseSequence())
		for _, r := range records {
			rebuilt.Add(int32(r.Offset-batch.BaseOffset()), r.Timestamp-batch.FirstTimestamp(), r.Key, r.Value, r.Headers)
		}
		again, err := rebuilt.Build(batch.BaseOffset(), batch.FirstTimestamp())
		if err != nil {
			t.Fatalf("rebuilding %d records: %v", len(records), err)
		}
		redecoded, err := again.Records()
		if err != nil {
			t.Fatalf("decoding the rebuilt batch: %v", err)
		}
		assertRecords(t, redecoded, records)
	})
}
