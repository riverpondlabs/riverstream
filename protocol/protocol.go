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
// frames read within limits, and the session a connection keeps between its
// requests.
package protocol

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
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
	// MaxBytes is the largest frame, its length prefix included, that a
	// connection may send. A larger one ends the connection. Zero allows
	// none.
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
// it read before.
//
// A connection may take IdleTimeout before the frame begins, and Timeout
// over each stretch of the frame's bytes.
func ReadFrame(conn net.Conn, buf []byte, limits FrameLimits) ([]byte, error) {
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
			grown := make([]byte, len(frame), roomFor(cap(frame), len(frame)+want, size))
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

// WriteFrame writes a frame: its four-byte big-endian length, and its bytes.
// A write may take Timeout.
func WriteFrame(conn net.Conn, frame []byte, limits FrameLimits) error {
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(frame)))
	if err := conn.SetWriteDeadline(deadline(limits.Timeout)); err != nil {
		return err
	}
	if _, err := conn.Write(prefix[:]); err != nil {
		return err
	}
	for len(frame) > 0 {
		if err := conn.SetWriteDeadline(deadline(limits.Timeout)); err != nil {
			return err
		}
		n := min(Chunk, len(frame))
		if _, err := conn.Write(frame[:n]); err != nil {
			return err
		}
		frame = frame[n:]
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
