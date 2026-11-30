package protocol

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
	"time"
)

// memoryConn is a connection that has a frame in it already, from the start
// of which it is read again.
type memoryConn struct {
	net.Conn
	frame *bytes.Reader
}

func (c *memoryConn) Read(p []byte) (int, error)      { return c.frame.Read(p) }
func (c *memoryConn) SetReadDeadline(time.Time) error { return nil }

// A frame's buffer doubles until it holds the frame, and no further.
func TestRoomForAFrame(t *testing.T) {
	cases := []struct {
		name       string
		have, need int
		size       int
		room       int
	}{
		{"nothing yet, with a chunk in hand", 0, Chunk, 3 * Chunk, Chunk},
		{"nothing yet, for a frame that may never arrive", 0, Chunk, 1 << 30, Chunk},
		{"a chunk, which doubles", Chunk, 2 * Chunk, 100 * Chunk, 2 * Chunk},
		{"twice the room is the frame", 2 * Chunk, 3 * Chunk, 3 * Chunk, 3 * Chunk},
		{"twice the room is past the frame, which is the room", 64 * Chunk, 65 * Chunk, 100 * Chunk, 100 * Chunk},
	}
	for _, c := range cases {
		if got := roomFor(c.have, c.need, c.size); got != c.room {
			t.Errorf("%s: roomFor(%d, %d, %d) = %d, want %d", c.name, c.have, c.need, c.size, got, c.room)
		}
	}
}

// A frame of several chunks is read back whole, into a buffer of its own
// size, with a buffer made for each doubling of its room and no more. A
// buffer grown a chunk at a time was copied whole for every chunk, which made
// a large frame a copying of its size squared over two chunks.
func TestReadFrameGrowsItsBufferByDoubling(t *testing.T) {
	// wire is a frame of n bytes of sevens, as it is on the wire.
	wire := func(n int) []byte {
		wire := make([]byte, 4+n)
		binary.BigEndian.PutUint32(wire, uint32(n))
		for i := 4; i < len(wire); i++ {
			wire[i] = 7
		}
		return wire
	}
	size := 5*Chunk + 1
	conn := &memoryConn{frame: bytes.NewReader(nil)}
	limits := FrameLimits{MaxBytes: 8 * Chunk}

	// allocsToRead is what is allocated to read the frame of the wire into
	// buf, which fails the test unless it comes back whole. last is what it
	// came back in.
	var last []byte
	allocsToRead := func(wire []byte, buf []byte) float64 {
		conn.frame.Reset(wire)
		var err error
		allocs := testing.AllocsPerRun(10, func() {
			conn.frame.Reset(wire)
			last, err = ReadFrame(conn, buf, limits)
		})
		if err != nil || len(last) != len(wire)-4 || !bytes.Equal(last, wire[4:]) {
			t.Fatalf("a frame of %d bytes came back as %d, err %v", len(wire)-4, len(last), err)
		}
		return allocs
	}

	// A frame of one byte takes a buffer for a chunk. One of five chunks and
	// a byte takes three more: for two chunks, for four, and for the frame,
	// which is not twice four.
	one := allocsToRead(wire(1), nil)
	if got := allocsToRead(wire(size), nil) - one; got != 3 {
		t.Errorf("a frame of five chunks and a byte takes %g buffers more than one of a byte, want 3", got)
	}
	if cap(last) != size {
		t.Errorf("the frame's buffer has room for %d bytes, want %d", cap(last), size)
	}
	// A frame that fits in the buffer is read into it, and takes none: one
	// fewer than the frame of one byte.
	if got := allocsToRead(wire(size), last); got != one-1 {
		t.Errorf("a frame read into a buffer that holds it takes %g allocations, want %g", got, one-1)
	}
}
