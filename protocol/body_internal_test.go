package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

// pieces is a body's source. It gives pieces of the sizes, in order, each
// from the one buffer it has, as a source that writes a piece at a time does:
// the second piece writes over the first.
type pieces struct {
	sizes []int
	// at is the piece to give next, and calls how many were asked for.
	at, calls int
	// err is what the source ends with where it is set, in place of io.EOF.
	err error
	buf []byte
}

func (p *pieces) next() ([]byte, error) {
	p.calls++
	if p.at == len(p.sizes) {
		if p.err != nil {
			return nil, p.err
		}
		return nil, io.EOF
	}
	n := p.sizes[p.at]
	p.at++
	// Every byte of a piece is its number, so that the wire says which
	// piece each byte came of.
	p.buf = append(p.buf[:0], bytes.Repeat([]byte{byte(p.at)}, n)...)
	return p.buf, nil
}

// wire is what the pieces come to on the wire: each in its turn.
func wire(sizes []int) []byte {
	var out []byte
	for i, n := range sizes {
		out = append(out, bytes.Repeat([]byte{byte(i + 1)}, n)...)
	}
	return out
}

func total(sizes []int) int {
	var n int
	for _, size := range sizes {
		n += size
	}
	return n
}

// writeBody writes a body of the pieces behind the head, and fails the test
// unless what was asked for is the error. It returns what went on the wire,
// how many bytes each write wrote, and whether the body was let go of once.
func writeBody(t *testing.T, head []byte, src *pieces, size int, err error) ([]byte, []int, bool) {
	t.Helper()
	done := 0
	c := &wireConn{}
	if got := NewBody(size, src.next, func() { done++ }).Write(c, head, FrameLimits{}); !errors.Is(got, err) {
		t.Fatalf("write: err %v, want %v", got, err)
	}
	return c.wire.Bytes(), c.sizes, done == 1
}

var bodyHead = []byte{0, 0, 0, 7, 0}

// A body goes out as one frame: its length, its head, and its pieces, which
// are put together. A body no larger than a chunk is one write, as a frame
// had whole is.
func TestABodyIsWrittenAsOneFrame(t *testing.T) {
	for _, c := range []struct {
		name  string
		sizes []int
	}{
		{"nothing", nil},
		{"one piece", []int{10}},
		{"pieces that are nothing", []int{0, 0, 30, 0}},
		{"pieces that come to less than a chunk", []int{1, 100, Chunk - 101}},
		{"pieces that come to a chunk", []int{Chunk / 3, Chunk / 3, Chunk - 2*(Chunk/3)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := &pieces{sizes: c.sizes}
			got, writes, letGo := writeBody(t, bodyHead, src, total(c.sizes), nil)
			if want := append(binary.BigEndian.AppendUint32(nil, uint32(len(bodyHead)+total(c.sizes))), bodyHead...); !bytes.Equal(got, append(want, wire(c.sizes)...)) {
				t.Errorf("on the wire is %d bytes, %v...; want the length, the head and the pieces", len(got), got[:min(len(got), 24)])
			}
			if len(writes) != 1 {
				t.Errorf("the body took writes of %v, want one", writes)
			}
			if !letGo {
				t.Errorf("the body was not let go of once")
			}
			if src.calls != len(c.sizes)+1 {
				t.Errorf("the source was asked %d times, want once for each piece and once to be told it is over", src.calls)
			}
		})
	}
}

// A body larger than a chunk goes out in writes of a chunk at the most, the
// first with the length and the head in it, and in no more writes than it
// takes: the end of a large piece goes in a write with what comes after it,
// and is not a write of its own.
func TestALargeBodyGoesOutInWritesOfAChunk(t *testing.T) {
	sizes := []int{10, 100, 3*Chunk + 5, 7, 20, Chunk - 1, 5, 2 * Chunk, 1}
	src := &pieces{sizes: sizes}
	got, writes, letGo := writeBody(t, bodyHead, src, total(sizes), nil)
	want := binary.BigEndian.AppendUint32(nil, uint32(len(bodyHead)+total(sizes)))
	want = append(append(want, bodyHead...), wire(sizes)...)
	if !bytes.Equal(got, want) {
		t.Fatalf("on the wire is %d bytes, want the %d of the length, the head and the pieces", len(got), len(want))
	}
	rest := total(sizes) - Chunk
	count := 1 + (rest+Chunk-1)/Chunk
	if len(writes) != count {
		t.Errorf("the body took writes of %v, want %d", writes, count)
	}
	for i, n := range writes {
		if most := Chunk + len(bodyHead) + FrameHeader; n > most {
			t.Errorf("write %d is %d bytes, want %d at the most", i, n, most)
		}
	}
	if !letGo {
		t.Errorf("the body was not let go of once")
	}
}

// A body that gives other than the bytes it said it has ends the connection:
// the length went out already, and a client would read what follows as the
// rest of the answer, or as the answer after it.
func TestABodyThatGivesOtherThanItsSizeFails(t *testing.T) {
	for _, c := range []struct {
		name  string
		sizes []int
		size  int
	}{
		{"a body that ends before its size", []int{10, 20}, 40},
		{"a body that gives nothing", nil, 1},
		{"a body that goes past its size", []int{10, 20}, 25},
	} {
		t.Run(c.name, func(t *testing.T) {
			src := &pieces{sizes: c.sizes}
			_, _, letGo := writeBody(t, bodyHead, src, c.size, errBodySize)
			if !letGo {
				t.Errorf("the body was not let go of")
			}
		})
	}
}

// A source that fails ends the body with its error, and the body is let go of.
func TestABodyEndsWithItsSourceSError(t *testing.T) {
	source := errors.New("a log that could not be read")
	src := &pieces{sizes: []int{10, 20}, err: source}
	if _, _, letGo := writeBody(t, bodyHead, src, 30, source); !letGo {
		t.Errorf("the body was not let go of")
	}
}
