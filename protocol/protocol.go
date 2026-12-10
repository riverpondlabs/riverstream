// Package protocol is the contract between the broker and the protocols it
// serves.
//
// A protocol is a Server. The broker gives it every connection a client
// makes, and the server speaks its protocol on the connection for as long as
// it lasts: the broker knows nothing of what is said on it. What the broker
// does own, for every protocol, is listening, TLS, the limits on what a
// connection may send, and shutting down without cutting a request short.
//
// The package also holds what every request-response protocol over a
// connection needs, so that one does not write it again: length-prefixed
// frames read within limits and written whole, frames received into storage
// lent for the frame alone, a frame's body written as it is had, and the
// session a connection keeps between its requests.
package protocol

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sort"
	"sync"
	"time"
)

// Server speaks one protocol on the connections the broker hands it.
type Server interface {
	// Name is the protocol's name, as a listener names the protocol it
	// serves.
	Name() string
	// Handle serves a connection until the client closes it or the
	// context ends. It owns the connection, and closes it before it
	// returns. The broker has done the TLS handshake, where the listener
	// has TLS.
	//
	// The context ends when the broker shuts down. What that says is to
	// answer the request in hand and return without reading another. The
	// request in hand must not be cut short by the context ending: a
	// server gives its work a context that does not end with it, and
	// bounds the work itself.
	Handle(ctx context.Context, conn net.Conn)
}

// FrameLimits bound the frames a connection may send, and how long it may
// take to send one.
//
// A zero FrameLimits allows no frame at all: a server that reads frames
// names its limit, and one that forgets to lets nothing in rather than
// everything.
type FrameLimits struct {
	// MaxBytes is the largest frame, not counting its four-byte length
	// prefix, that a connection may send. A larger one ends the connection.
	// Zero allows none.
	MaxBytes int
	// IdleTimeout is how long a connection may go before it starts a
	// frame. Zero lets it go for good.
	IdleTimeout time.Duration
	// Timeout is how long any one read or write of a frame's bytes may
	// take. Zero lets it take as long as it takes.
	Timeout time.Duration
}

// ErrFrameTooLarge reports a frame beyond the limits: the connection is
// reading more than it is allowed to.
var ErrFrameTooLarge = errors.New("protocol: frame is over the limit")

// Chunk is the most that is read of a frame at a time, so that a frame
// declaring a large body does not get it allocated before it arrives.
const Chunk = 64 << 10

// ReadFrame reads one frame from the connection: a four-byte big-endian
// length, and then that many bytes. It returns the frame's bytes, which are
// in buf's storage when they fit and in storage of their own when they do
// not, so that a caller that hands the last frame's slice back reuses what
// it read before. A server with connections to spare receives with Receive.
//
// A connection may take IdleTimeout before the frame begins, and Timeout
// over each stretch of the frame's bytes.
func ReadFrame(conn net.Conn, buf []byte, limits FrameLimits) ([]byte, error) {
	return readFrame(conn, buf, limits, func(frame []byte, room int) []byte {
		return make([]byte, len(frame), room)
	})
}

// Received is a frame received by Receive: its bytes, and the storage they are
// in, which Release gives back. The zero value is no frame, which Release
// lets go of.
type Received struct {
	frame   []byte
	storage *[]byte
}

// Bytes returns the frame's bytes. The length is not among them.
func (r Received) Bytes() []byte { return r.frame }

// Receive reads one frame as ReadFrame does, into storage the package lends
// for the frame alone: a connection holds none of it while it waits for a
// frame, and holds it only until the frame is released. A server that serves
// its connections this way has any number of them idle at the cost of their
// goroutines. One that read into a buffer of its own had a chunk of storage
// made for every connection before a byte came on it, and kept the largest
// frame a connection ever sent for as long as the connection lasted.
//
// The storage grows as the frame arrives, as ReadFrame's does: a frame that
// is declared and never arrives has no more lent for it than the chunk in
// hand. What was read of a frame that failed is returned too, to be
// released with the rest.
func Receive(conn net.Conn, limits FrameLimits) (Received, error) {
	var storage *[]byte
	frame, err := readFrame(conn, nil, limits, func(frame []byte, room int) []byte {
		grown, fresh := take(room)
		// What the frame was in is let go of once its bytes are over.
		Release(Received{storage: storage})
		storage = fresh
		grown = grown[:len(frame)]
		copy(grown, frame)
		return grown
	})
	return Received{frame: frame, storage: storage}, err
}

// Release gives back the storage a frame was received in, for the next frame
// of any connection. Hand it what Receive returned, once nothing refers to
// the frame: storage given here is lent on, to be written over.
func Release(received Received) {
	if received.storage == nil {
		return
	}
	room := cap(*received.storage)
	class := sort.SearchInts(lentSizes, room)
	// Storage of a size that is not lent, the frame's own past every size, is
	// the garbage collector's.
	if class == len(lentSizes) || lentSizes[class] != room {
		return
	}
	lent[class].Put(received.storage)
}

// lentMin is the least storage lent.
const lentMin = 4 << 10

// lentSizes are the sizes storage is lent in: the powers of two from lentMin,
// and between each two of them half again the lesser. A frame takes the
// smallest with room for what it has asked for so far, which is at most half
// again that, where the powers alone would have it take up to twice.
var lentSizes = func() (sizes []int) {
	for power := lentMin; power <= 128<<20; power *= 2 {
		sizes = append(sizes, power, power*3/2)
	}
	return sizes
}()

// lent is the storage of each size that has been released and not lent
// again. What is here is lent again before more is made, so that a stream of
// frames takes no storage but what is in hand; and what stands here is the
// garbage collector's at its next go, so that nothing is held for a load
// that is over.
//
// What is lent is a pointer to the storage, so that lending it on takes no
// allocation of its own.
var lent = make([]sync.Pool, len(lentSizes))

// take returns storage with room for at least room bytes, lent, and a pointer
// to it to release by.
func take(room int) ([]byte, *[]byte) {
	class := sort.SearchInts(lentSizes, room)
	if class == len(lentSizes) {
		// Past every size lent: storage of the frame's own.
		storage := new([]byte)
		*storage = make([]byte, room)
		return *storage, storage
	}
	if storage, ok := lent[class].Get().(*[]byte); ok {
		return *storage, storage
	}
	storage := new([]byte)
	*storage = make([]byte, lentSizes[class])
	return *storage, storage
}

// readFrame reads one frame as ReadFrame says. grow makes a frame's storage
// over, with room for room bytes: what there is of the frame is copied into
// what it returns.
func readFrame(conn net.Conn, buf []byte, limits FrameLimits, grow func(frame []byte, room int) []byte) ([]byte, error) {
	if err := conn.SetReadDeadline(deadline(limits.IdleTimeout)); err != nil {
		return buf, err
	}
	var prefix [4]byte
	if _, err := io.ReadFull(conn, prefix[:]); err != nil {
		return buf, err
	}
	// The length counts the bytes after the prefix, and is never signed.
	rawSize := binary.BigEndian.Uint32(prefix[:])
	if uint64(rawSize) > uint64(limits.MaxBytes) {
		return buf, ErrFrameTooLarge
	}
	size := int(rawSize)
	if size < 0 {
		// A 32-bit int cannot hold a frame this large; the limit above
		// would have refused it already on any real configuration.
		return buf, ErrFrameTooLarge
	}
	frame := buf[:0]
	for len(frame) < size {
		want := min(Chunk, size-len(frame))
		if cap(frame)-len(frame) < want {
			grown := grow(frame, roomFor(cap(frame), len(frame)+want, size))
			copy(grown, frame)
			frame = grown
		}
		start := len(frame)
		if err := conn.SetReadDeadline(deadline(limits.Timeout)); err != nil {
			return frame, err
		}
		if _, err := io.ReadFull(conn, frame[start:start+want]); err != nil {
			return frame, err
		}
		frame = frame[:start+want]
	}
	return frame, nil
}

// FrameHeader is the bytes a frame's length takes in front of the frame's
// bytes.
const FrameHeader = 4

// Frame is a frame ready to be written: its length in the first FrameHeader
// bytes, and the bytes the length counts. Write writes the length in itself,
// so that a frame is one buffer from end to end. A frame is made with
// NewFrame, to have its bytes appended to it, or with Framed; a body that is
// not behind its length cannot be written for one, as Write is the frame's
// method and not a body's.
type Frame []byte

// NewFrame returns a frame with room for size bytes after its length, and
// none in it yet: what is appended to it is what the frame says.
func NewFrame(size int) Frame {
	return make(Frame, FrameHeader, FrameHeader+size)
}

// Framed returns a frame that holds a copy of body behind its length.
func Framed(body []byte) Frame {
	return append(make(Frame, FrameHeader, FrameHeader+len(body)), body...)
}

// Bytes returns the frame's bytes: the ones its length counts.
func (f Frame) Bytes() []byte { return f[FrameHeader:] }

// errShortFrame reports a frame too short to hold a length.
var errShortFrame = errors.New("protocol: a frame is shorter than its length")

// Write writes the frame to the connection: its length, and the bytes the
// length counts, a Chunk at a time. A write may take Timeout.
//
// The length and the bytes go in one write. Written apart they are two
// segments on the wire, and a network between the broker and its client that
// holds a small one back until the one before it is acknowledged, as Nagle's
// algorithm has a relay do, holds every answer back with it.
func (f Frame) Write(conn net.Conn, limits FrameLimits) error {
	if len(f) < FrameHeader {
		return errShortFrame
	}
	binary.BigEndian.PutUint32(f, uint32(len(f)-FrameHeader))
	for len(f) > 0 {
		n := min(Chunk, len(f))
		if err := writeChunk(conn, f[:n], limits); err != nil {
			return err
		}
		f = f[n:]
	}
	return nil
}

// writeChunk writes p on the connection, with the limits' Timeout.
func writeChunk(conn net.Conn, p []byte, limits FrameLimits) error {
	if err := conn.SetWriteDeadline(deadline(limits.Timeout)); err != nil {
		return err
	}
	_, err := conn.Write(p)
	return err
}

// errBodySize reports a body that gave other than the bytes it said it had.
var errBodySize = errors.New("protocol: a body gave other than its size")

// Body is the rest of a frame behind a head, written as it is had and not
// before: an answer whose bytes are made as they go out, as a fetch's records
// are read from their log a window at a time. An answer had whole before a
// byte of it went out had the broker keep all of it for as long as the client
// took to read it, however much the client had asked for.
//
// What a body holds while it is written is the piece in hand, and no more.
type Body struct {
	// Size is how many bytes the body has. It goes into the frame's length
	// before any of them does, so it is what the client reads: a body that
	// gives other than its size ends the connection, rather than leave the
	// client reading an answer that is not one.
	Size int
	// next gives the body's bytes, a piece at a time, and ends with io.EOF.
	// A piece is written before the next is asked for, and from then on is
	// the source's to use again.
	next func() ([]byte, error)
	// done releases what the body held. It is called once the body has been
	// written, or given up on. It may be nil.
	done func()
}

// NewBody returns a body of size bytes, which next gives a piece at a time.
// done is called once the body has been written, or given up on, and may be
// nil.
func NewBody(size int, next func() ([]byte, error), done func()) Body {
	return Body{Size: size, next: next, done: done}
}

// Write writes the frame on the connection: its length, then head, then the
// body a piece at a time. head is what stands between the length and the
// body. A write may take the limits' Timeout.
//
// The bytes go out in writes of a Chunk at the most: pieces are put together
// into one until the write is full, and a piece larger than what is left of
// the write goes out from where it is, a Chunk at a time. The length and the
// head go in the first write, with all of a body that is no larger than a
// Chunk, as a frame had whole goes out (see Frame.Write): many small writes
// are many segments on the wire.
func (b Body) Write(conn net.Conn, head []byte, limits FrameLimits) error {
	if b.done != nil {
		defer b.done()
	}
	buf := make([]byte, 0, FrameHeader+len(head)+min(b.Size, Chunk))
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(head)+b.Size))
	buf = append(buf, head...)
	given, piece, ended := 0, []byte(nil), false
	for {
		if len(piece) > 0 {
			// The end of a piece, less than a write, goes in with
			// what comes after it.
			buf = append(buf, piece...)
			piece = nil
		}
		// Pieces that fit whole go in with what is there already.
		for len(buf) < cap(buf) && !ended {
			p, err := b.next()
			if err == io.EOF {
				ended = true
				break
			}
			if err != nil {
				return err
			}
			given += len(p)
			if given > b.Size {
				return errBodySize
			}
			n := min(len(p), cap(buf)-len(buf))
			buf = append(buf, p[:n]...)
			piece = p[n:]
			if len(piece) > 0 {
				break
			}
		}
		if len(buf) > 0 {
			if err := writeChunk(conn, buf, limits); err != nil {
				return err
			}
		}
		buf = buf[:0]
		for len(piece) > Chunk {
			if err := writeChunk(conn, piece[:Chunk], limits); err != nil {
				return err
			}
			piece = piece[Chunk:]
		}
		if ended && len(piece) == 0 {
			break
		}
	}
	if given != b.Size {
		return errBodySize
	}
	return nil
}

// roomFor is the capacity of a frame's buffer that has room for less than
// need bytes of a frame of size: twice the room it has, at the least need and
// at the most size.
//
// A frame that never arrives still has no more allocated for it than the
// chunk in hand. One that arrives is no longer copied whole for every chunk
// of it, which made the reading of a large frame a copying of its size
// squared over two chunks: a hundred megabytes were copied eighty gigabytes'
// worth to be read.
func roomFor(have, need, size int) int {
	return min(size, max(2*have, need))
}

// deadline is when a timeout of d from now ends, or none at all for zero.
func deadline(d time.Duration) time.Time {
	if d <= 0 {
		return time.Time{}
	}
	return time.Now().Add(d)
}

// Session is what a connection keeps between its requests. A protocol that
// authenticates records who is on the connection here, and whatever else it
// keeps about the connection is its own.
type Session struct {
	mu            sync.RWMutex
	principal     string
	authenticated bool
}

// Authenticate records that the principal is on the session. A protocol
// calls it once it has checked that they are who they say.
func (s *Session) Authenticate(principal string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.principal, s.authenticated = principal, true
}

// Principal is who is on the session, and whether anyone has authenticated.
func (s *Session) Principal() (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.principal, s.authenticated
}

// Observer is told of what a server does, for a broker that keeps count.
// Every method is called from a connection's own goroutine, and must not
// hold it up: what is done with what is told is the observer's own affair.
//
// The interface is the protocol's, so that one observer counts every
// protocol a broker serves; a protocol package names it as its own.
type Observer interface {
	// ConnectionOpened says a connection was taken, and ConnectionClosed
	// that it is let go.
	ConnectionOpened()
	ConnectionClosed()
	// Request says a request was answered, by the API's name, with the
	// bytes of the request and of its answer, how long answering took, and
	// whether the answer could not be given because of an error.
	Request(api string, requestBytes, responseBytes int, took time.Duration, failed bool)
}
