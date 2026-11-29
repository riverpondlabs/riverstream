package record

import (
	"fmt"
	"testing"
)

// benchBatch is a batch of 500 records of 100 bytes each.
func benchBatch(b *testing.B, codec Codec) *Batch {
	builder := NewBuilder().SetCompression(codec)
	for i := range 500 {
		builder.Add(int32(i), int64(i), []byte(fmt.Sprintf("key-%06d", i)), make([]byte, 100), nil)
	}
	return mustBuild(b, builder, 0, 0)
}

func BenchmarkBuild(b *testing.B) {
	for _, codec := range codecs {
		b.Run(codec.String(), func(b *testing.B) {
			key := []byte("key")
			value := make([]byte, 100)
			for b.Loop() {
				builder := NewBuilder().SetCompression(codec)
				for range 100 {
					builder.Add(0, 0, key, value, nil)
				}
				if _, err := builder.Build(0, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkParse(b *testing.B) {
	for _, codec := range codecs {
		b.Run(codec.String(), func(b *testing.B) {
			raw := benchBatch(b, codec).Bytes()
			for b.Loop() {
				if _, err := Parse(raw); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkRecords(b *testing.B) {
	for _, codec := range codecs {
		b.Run(codec.String(), func(b *testing.B) {
			batch := benchBatch(b, codec)
			for b.Loop() {
				if _, err := batch.Records(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
