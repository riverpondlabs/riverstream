package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"runtime"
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

// sevens is a frame of n bytes of sevens, as it is on the wire.
func sevens(n int) []byte {
	wire := make([]byte, 4+n)
	binary.BigEndian.PutUint32(wire, uint32(n))
	for i := 4; i < len(wire); i++ {
		wire[i] = 7
	}
	return wire
}

// A frame received comes back as one read: whole, with the room ReadFrame
// would have given it at the least, and half again that at the most, where
// the sizes lent are the powers of two with half again each between them.
func TestReceiveReadsWhatReadFrameReads(t *testing.T) {
	conn := &memoryConn{frame: bytes.NewReader(nil)}
	limits := FrameLimits{MaxBytes: 128 * Chunk}
	for _, size := range []int{1, 100, lentMin, lentMin + 1, 6 * lentMin, Chunk - 1, Chunk, Chunk + 1, 5*Chunk + 1, 100*Chunk + 1} {
		wire := sevens(size)
		conn.frame.Reset(wire)
		want, err := ReadFrame(conn, nil, limits)
		if err != nil {
			t.Fatalf("a frame of %d bytes read: %v", size, err)
		}
		conn.frame.Reset(wire)
		got, err := Receive(conn, limits)
		if err != nil || !bytes.Equal(got.Bytes(), want) {
			t.Fatalf("a frame of %d bytes received: %d bytes, err %v", size, len(got.Bytes()), err)
		}
		if room := cap(got.Bytes()); room < cap(want) || room > max(lentMin, cap(want)*3/2) {
			t.Errorf("a frame of %d bytes was received in room for %d, want %d to %d", size, room, cap(want), max(lentMin, cap(want)*3/2))
		}
		Release(got)
	}
}

// Storage released is lent to the next frame, whatever connection it comes
// on. One processor is kept to for it: the store a frame is lent from is the
// processor's own. Under the race detector a fourth of what is released is
// dropped on purpose, to shake races out, so the frames are received until
// the storage comes back, which is within a few goes.
func TestReleasedStorageIsLentAgain(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	conn := &memoryConn{frame: bytes.NewReader(nil)}
	limits := FrameLimits{MaxBytes: Chunk}
	receive := func() Received {
		conn.frame.Reset(sevens(100))
		frame, err := Receive(conn, limits)
		if err != nil {
			t.Fatalf("a frame of 100 bytes: %v", err)
		}
		return frame
	}
	for range 20 {
		first := receive()
		Release(first)
		second := receive()
		Release(second)
		if &second.Bytes()[:1][0] == &first.Bytes()[:1][0] {
			return
		}
	}
	t.Errorf("twenty frames received one after the other took storage of their own, want the one released before lent again")
}

// Nothing is made for a frame before its length is in, and once it is, no
// more than the chunk in hand: a frame that is declared and never arrives has
// a chunk made for it, and no more.
func TestNothingIsMadeBeforeAFrameArrives(t *testing.T) {
	conn := &memoryConn{frame: bytes.NewReader(nil)}
	var rooms []int
	grow := func(frame []byte, room int) []byte {
		rooms = append(rooms, room)
		return make([]byte, len(frame), room)
	}
	limits := FrameLimits{MaxBytes: 8 * Chunk}
	conn.frame.Reset(nil)
	if _, err := readFrame(conn, nil, limits, grow); err == nil {
		t.Fatal("a connection that sent nothing was read without an error")
	}
	if len(rooms) != 0 {
		t.Errorf("a frame that was not begun had storage made for it %d times, want none", len(rooms))
	}
	// A length that says eight chunks are coming, and no byte of them.
	conn.frame.Reset([]byte{0, 0x08, 0, 0})
	if _, err := readFrame(conn, nil, limits, grow); err == nil {
		t.Fatal("a frame without its bytes was read without an error")
	}
	if len(rooms) != 1 || rooms[0] != Chunk {
		t.Errorf("a frame that never arrived had storage made for %v bytes, want one chunk alone", rooms)
	}
}

// wireConn keeps what is written to it, and counts the writes.
type wireConn struct {
	net.Conn
	writes int
	// sizes is how many bytes each write wrote.
	sizes []int
	wire  bytes.Buffer
}

func (c *wireConn) Write(p []byte) (int, error) {
	c.writes++
	c.sizes = append(c.sizes, len(p))
	return c.wire.Write(p)
}

func (c *wireConn) SetWriteDeadline(time.Time) error { return nil }

// A frame goes on a connection in one write, its length first. The length
// and the bytes written apart are two segments on the wire, and a relay that
// holds the second back until the first is acknowledged holds the answer back
// with it.
func TestAFrameIsWrittenInOneGo(t *testing.T) {
	c := &wireConn{}
	if err := Framed([]byte("answer")).Write(c, FrameLimits{}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if c.writes != 1 {
		t.Errorf("the frame took %d writes, want 1", c.writes)
	}
	if want := append([]byte{0, 0, 0, 6}, "answer"...); !bytes.Equal(c.wire.Bytes(), want) {
		t.Errorf("on the wire: % x, want % x", c.wire.Bytes(), want)
	}
}

// What is appended to a frame made with NewFrame is the frame, behind a
// length the frame did not have until it was written.
func TestAFrameIsBuiltBehindItsLength(t *testing.T) {
	frame := NewFrame(8)
	frame = append(frame, "made up"...)
	if got := frame.Bytes(); string(got) != "made up" {
		t.Fatalf("the frame says %q, want %q", got, "made up")
	}
	c := &wireConn{}
	if err := frame.Write(c, FrameLimits{}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if want := append([]byte{0, 0, 0, 7}, "made up"...); !bytes.Equal(c.wire.Bytes(), want) {
		t.Errorf("on the wire: % x, want % x", c.wire.Bytes(), want)
	}
}

// A frame past a chunk is written a chunk at a time, and comes back whole.
func TestALargeFrameIsWrittenInChunks(t *testing.T) {
	body := bytes.Repeat([]byte{7}, 2*Chunk+1)
	c := &wireConn{}
	if err := Framed(body).Write(c, FrameLimits{}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if c.writes != 3 {
		t.Errorf("a frame of two chunks and a byte took %d writes, want 3", c.writes)
	}
	wire := c.wire.Bytes()
	if len(wire) != FrameHeader+len(body) || int(binary.BigEndian.Uint32(wire)) != len(body) || !bytes.Equal(wire[FrameHeader:], body) {
		t.Errorf("on the wire: %d bytes, the first four % x", len(wire), wire[:FrameHeader])
	}
}

// Framed holds a copy of its body: what the caller does with the body
// afterwards is of no consequence.
func TestFramedCopiesItsBody(t *testing.T) {
	body := []byte("answer")
	frame := Framed(body)
	body[0] = 'A'
	if got := frame.Bytes(); string(got) != "answer" {
		t.Errorf("the frame says %q, want %q", got, "answer")
	}
}

// A frame too short to hold a length writes nothing.
func TestAFrameShorterThanItsLengthIsRefused(t *testing.T) {
	c := &wireConn{}
	short := Frame{0}
	if err := short.Write(c, FrameLimits{}); !errors.Is(err, errShortFrame) {
		t.Errorf("err = %v, want errShortFrame", err)
	}
	if c.writes != 0 {
		t.Errorf("%d writes were made for a frame with no length", c.writes)
	}
}
