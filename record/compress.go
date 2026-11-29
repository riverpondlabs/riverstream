package record

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// newZstdEncoder builds the encoder EncodeAll shares; an Encoder is safe for
// concurrent use.
var newZstdEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
})

// compress appends to dst the bytes src encoded with codec.
func compress(dst []byte, codec Codec, src []byte) ([]byte, error) {
	switch codec {
	case None:
		return append(dst, src...), nil
	case Gzip:
		encoded, err := gzipCompress(src)
		if err != nil {
			return dst, err
		}
		return append(dst, encoded...), nil
	case Snappy:
		// snappy.Encode drops dst and allocates afresh when dst has
		// too little room for the worst case, so it is given a buffer
		// of its own rather than the batch's header.
		block := snappy.Encode(nil, src)
		return append(dst, block...), nil
	case LZ4:
		encoded, err := lz4Compress(src)
		if err != nil {
			return dst, err
		}
		return append(dst, encoded...), nil
	case Zstd:
		enc, err := newZstdEncoder()
		if err != nil {
			return dst, err
		}
		return enc.EncodeAll(src, dst), nil
	default:
		return dst, fmt.Errorf("%w: %d", ErrUnknownCodec, int8(codec))
	}
}

// decompress decodes src, which codec encoded, and allows at most limit
// decoded bytes. limit must be positive.
func decompress(src []byte, codec Codec, limit int) ([]byte, error) {
	switch codec {
	case None:
		if len(src) > limit {
			return nil, tooLarge(limit)
		}
		return src, nil
	case Gzip:
		r, err := gzip.NewReader(bytes.NewReader(src))
		if err != nil {
			return nil, corruptf("gzip: %v", err)
		}
		defer func() { _ = r.Close() }()
		return readLimited(r, "gzip", limit)
	case Snappy:
		return snappyDecode(src, limit)
	case LZ4:
		return readLimited(lz4.NewReader(bytes.NewReader(src)), "lz4", limit)
	case Zstd:
		dec, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(uint64(limit)))
		if err != nil {
			return nil, err
		}
		defer dec.Close()
		dst, err := dec.DecodeAll(src, nil)
		if errors.Is(err, zstd.ErrDecoderSizeExceeded) {
			return nil, tooLarge(limit)
		}
		if err != nil {
			return nil, corruptf("zstd: %v", err)
		}
		return dst, nil
	default:
		return nil, fmt.Errorf("%w: %d", ErrUnknownCodec, int8(codec))
	}
}

// gzipCompress compresses src as one gzip stream at the library's default level.
func gzipCompress(src []byte) ([]byte, error) {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(src); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// lz4Compress compresses src as one LZ4 frame, the framing clients expect. A
// bare LZ4 block would not be recognized.
func lz4Compress(src []byte) ([]byte, error) {
	var buf bytes.Buffer
	w := lz4.NewWriter(&buf)
	if _, err := w.Write(src); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// readLimited reads r to its end and allows at most limit bytes. Reading one
// byte past the limit tells a stream that is merely large from one that ended.
func readLimited(r io.Reader, codec string, limit int) ([]byte, error) {
	out, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, corruptf("%s: %v", codec, err)
	}
	if len(out) > limit {
		return nil, tooLarge(limit)
	}
	return out, nil
}

// xerialMagic starts the chunked framing some older clients wrap snappy in.
// Every other snappy stream is a single raw block.
const xerialMagic = "\x82SNAPPY\x00"

// snappyDecode decodes a raw snappy block or an xerial-framed stream of them.
func snappyDecode(src []byte, limit int) ([]byte, error) {
	if len(src) < 16 || string(src[:len(xerialMagic)]) != xerialMagic {
		return snappyDecodeBlock(src, limit)
	}
	// After the magic, the header carries a format version and a
	// compatible version, four bytes each, before the first chunk.
	const xerialPrefix = len(xerialMagic) + 8
	if len(src) < xerialPrefix {
		return nil, corruptf("snappy: xerial header is truncated")
	}
	out := make([]byte, 0, min(len(src)*2, limit))
	for pos := xerialPrefix; pos < len(src); {
		if len(src)-pos < 4 {
			return nil, corruptf("snappy: xerial chunk length is truncated")
		}
		n := int(binary.BigEndian.Uint32(src[pos:]))
		pos += 4
		if n > len(src)-pos {
			return nil, corruptf("snappy: xerial chunk of %d bytes exceeds the %d bytes left", n, len(src)-pos)
		}
		block, err := snappyDecodeBlock(src[pos:pos+n], limit-len(out))
		if err != nil {
			return nil, err
		}
		out = append(out, block...)
		pos += n
	}
	return out, nil
}

// snappyDecodeBlock decodes one raw snappy block of at most limit bytes.
func snappyDecodeBlock(src []byte, limit int) ([]byte, error) {
	n, err := snappy.DecodedLen(src)
	if err != nil {
		return nil, corruptf("snappy: %v", err)
	}
	if n > limit {
		return nil, tooLarge(limit)
	}
	dst := make([]byte, n)
	if _, err := snappy.Decode(dst, src); err != nil {
		return nil, corruptf("snappy: %v", err)
	}
	return dst, nil
}

func tooLarge(limit int) error {
	return fmt.Errorf("%w: limit is %d bytes", ErrTooLarge, limit)
}
