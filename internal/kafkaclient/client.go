// Package kafkaclient is a small client of the Kafka protocol, built on
// kmsg and nothing else. It is for the broker's own command line tools and
// tests, which need to speak the wire and no more: one connection, one
// request at a time, each answered in turn.
//
// A request is sent at the version it is set to, and the answer is read at
// that version. Which versions a broker speaks is its ApiVersions to say.
package kafkaclient

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Client is one connection to a broker. It is safe for concurrent use:
// requests are sent one at a time, in the order they come.
type Client struct {
	conn net.Conn
	// next is the correlation id the next request takes.
	next int32
	// mu keeps the requests one at a time, each with its answer.
	mu sync.Mutex
	// buf is the storage of the last frame read, reused for the next.
	buf []byte
	// closed says whether the connection was closed, by Close or by an
	// answer that misplaced the rest.
	closed bool
}

// ErrClosed reports a request on a connection that was closed.
var ErrClosed = errors.New("kafkaclient: the connection is closed")

// How much the client reads and how long it waits when the context says
// nothing of it.
const (
	maxFrameBytes = 100 << 20
	ioTimeout     = time.Minute
	clientID      = "riverstream"
)

// Dial connects to a broker over a plain connection.
func Dial(ctx context.Context, addr string) (*Client, error) {
	return DialTLS(ctx, addr, nil)
}

// DialTLS connects to a broker, over TLS with the configuration when there
// is one. The handshake is made before the client is returned, so that a
// broker whose certificate is not trusted is refused here rather than at
// the first request.
func DialTLS(ctx context.Context, addr string, cfg *tls.Config) (*Client, error) {
	conn, err := new(net.Dialer).DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if cfg != nil {
		// A client that names no server has the broker's host checked.
		if cfg.ServerName == "" {
			cfg = cfg.Clone()
			if host, _, err := net.SplitHostPort(addr); err == nil {
				cfg.ServerName = host
			}
		}
		tlsConn := tls.Client(conn, cfg)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		conn = tlsConn
	}
	return &Client{conn: conn}, nil
}

// Close closes the connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.conn.Close()
}

// Request sends a request at the version it is set to, and returns the
// broker's answer, read at the same version into the response of its kind.
// The context bounds the wait for the answer. It implements kmsg.Requestor.
func (c *Client) Request(ctx context.Context, req kmsg.Request) (kmsg.Response, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if err := c.prepare(ctx); err != nil {
		return nil, err
	}
	// The id is spent whether the answer comes or not: a client never
	// reuses one.
	id := c.next
	c.next++
	frame, err := requestFrame(id, req)
	if err != nil {
		return nil, err
	}
	if err := protocol.WriteFrame(c.conn, frame, limits()); err != nil {
		return nil, err
	}
	if err := c.prepare(ctx); err != nil {
		return nil, err
	}
	return c.readAnswer(req, id)
}

// Send sends a request that the broker is not to answer, such as a produce
// that asks for no acknowledgements.
func (c *Client) Send(req kmsg.Request) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	id := c.next
	c.next++
	frame, err := requestFrame(id, req)
	if err != nil {
		return err
	}
	return protocol.WriteFrame(c.conn, frame, limits())
}

// Token sends a bare SASL token, as version 0 of the handshake carries an
// exchange in, and returns the broker's. The context bounds the wait.
func (c *Client) Token(ctx context.Context, token []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if err := c.prepare(ctx); err != nil {
		return nil, err
	}
	if err := protocol.WriteFrame(c.conn, token, limits()); err != nil {
		return nil, err
	}
	if err := c.prepare(ctx); err != nil {
		return nil, err
	}
	frame, err := protocol.ReadFrame(c.conn, c.buf, limits())
	c.buf = frame
	return frame, err
}

// prepare gives up when the context already has, and bounds the
// connection's reads and writes by when it ends.
func (c *Client) prepare(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.conn.SetDeadline(deadlineOf(ctx))
}

// readAnswer reads the answer with the correlation id. A frame that is not
// it, such as one left over from a request that timed out, misplaces
// everything after it: the connection is closed over it.
func (c *Client) readAnswer(req kmsg.Request, id int32) (kmsg.Response, error) {
	frame, err := protocol.ReadFrame(c.conn, c.buf, limits())
	c.buf = frame
	if err != nil {
		return nil, err
	}
	if len(frame) < 4 {
		return nil, c.strand(fmt.Errorf("kafkaclient: a %d-byte answer is no answer", len(frame)))
	}
	if got := int32(binary.BigEndian.Uint32(frame)); got != id {
		return nil, c.strand(fmt.Errorf("kafkaclient: the answer is to request %d, and not %d", got, id))
	}
	resp := req.ResponseKind()
	resp.SetVersion(req.GetVersion())
	body := frame[4:]
	if resp.IsFlexible() && req.Key() != int16(kmsg.ApiVersions) {
		// The response header ends with an empty tag section. ApiVersions
		// is the exception: its response header is never flexible
		// (KIP-511), so that a client which asked in a version the broker
		// does not know can still read the answer's head.
		body = body[1:]
	}
	if req.Key() == int16(kmsg.ApiVersions) && len(body) >= 2 && int16(binary.BigEndian.Uint16(body)) == 35 {
		// An answer to a version the broker does not speak comes with its
		// body written in version 0, whatever the version asked in, and
		// names the version to ask in instead.
		resp.SetVersion(0)
	}
	if err := resp.ReadFrom(body); err != nil {
		return nil, fmt.Errorf("kafkaclient: the answer to %s does not read: %w", kmsg.NameForKey(req.Key()), err)
	}
	return resp, nil
}

// strand closes the connection over an error that made it unusable, and
// returns the error.
func (c *Client) strand(err error) error {
	c.closed = true
	_ = c.conn.Close()
	return err
}

// requestFrame writes a request's header and body, as one frame's bytes.
// The client id is a nullable string in every version of the header; a
// flexible version ends the header with an empty tag section.
func requestFrame(correlationID int32, req kmsg.Request) ([]byte, error) {
	body := req.AppendTo(nil)
	if body == nil {
		// A request with nothing to say, such as ApiVersions version 0,
		// encodes to nothing.
		body = []byte{}
	}
	frame := make([]byte, 0, len(body)+16)
	frame = binary.BigEndian.AppendUint16(frame, uint16(req.Key()))
	frame = binary.BigEndian.AppendUint16(frame, uint16(req.GetVersion()))
	frame = binary.BigEndian.AppendUint32(frame, uint32(correlationID))
	frame = binary.BigEndian.AppendUint16(frame, uint16(len(clientID)))
	frame = append(frame, clientID...)
	if req.IsFlexible() {
		frame = append(frame, 0)
	}
	return append(frame, body...), nil
}

// limits are how long a frame may be and how long the connection may take
// over one.
func limits() protocol.FrameLimits {
	return protocol.FrameLimits{MaxBytes: maxFrameBytes, Timeout: ioTimeout}
}

// deadlineOf is when the context ends, or none at all when it does not.
func deadlineOf(ctx context.Context) time.Time {
	if ends, ok := ctx.Deadline(); ok {
		return ends
	}
	return time.Time{}
}
