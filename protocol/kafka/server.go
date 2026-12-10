package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Server speaks the Kafka protocol over the connections the broker hands it.
// It is safe for concurrent use: every connection is served on its own.
type Server struct {
	cfg    Config
	engine engineAPI
	groups engine.GroupCoordinator
	log    *slog.Logger
	// limits bound a connection's frames.
	limits protocol.FrameLimits
	routes map[kmsg.Key]*route
	// apiKeys is the ApiVersions answer, made once from the routes.
	apiKeys []kmsg.ApiVersionsResponseApiKey
}

// New returns a server answering requests with the engine. e is what the
// protocol needs of an engine, which *engine.Engine satisfies; a test may
// hand it a stand-in.
func New(cfg Config, e engineAPI) (*Server, error) {
	if e == nil {
		return nil, errors.New("kafka: New needs an engine")
	}
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	groups := e.GroupCoordinator()
	if groups == nil {
		return nil, errors.New("kafka: New needs an engine with a consumer group coordinator")
	}
	s := &Server{
		cfg:    cfg,
		engine: e,
		groups: groups,
		log:    cfg.Logger.With("protocol", Name),
		limits: cfg.frameLimits(cfg.MaxFrameBytes),
		routes: map[kmsg.Key]*route{},
	}
	s.buildRoutes()
	s.apiKeys = s.apiVersions()
	return s, nil
}

// Config returns the server's configuration, with its defaults filled in.
func (s *Server) Config() Config {
	return s.cfg
}

// Name is the protocol's name.
func (s *Server) Name() string {
	return Name
}

// The reasons a connection is closed on a request, none of which is a fault
// of the broker's.
var (
	errNotAuthenticated = errors.New("kafka: a request came before the connection authenticated")
	errNoRoute          = errors.New("kafka: a request the broker does not answer")
	errUnsupported      = errors.New("kafka: a version the broker does not answer")
)

// connection is one client connection, with what it keeps between requests.
type connection struct {
	server  *Server
	conn    net.Conn
	session *protocol.Session
	// exchange is the SASL exchange in progress, if there is one.
	exchange auth.Exchange
	// rawSASL says the client is speaking SASL v0: in bare packets, and not
	// in requests.
	rawSASL bool
}

// Handle serves a connection until the client closes it or the context ends.
// A request in hand when the context ends is answered first: its work is
// done with a context that does not end with it. A request that waits for
// something else, such as a fetch waiting for records, is bounded by its own
// wait and not by the client: one that goes away meanwhile leaves the work to
// run to that bound, and the connection is closed when the answer cannot be
// written.
func (s *Server) Handle(ctx context.Context, netConn net.Conn) {
	c := &connection{server: s, conn: netConn, session: &protocol.Session{}}
	defer func() { _ = netConn.Close() }()
	s.connectionOpened()
	defer s.connectionClosed()
	work := context.WithoutCancel(ctx)
	for {
		if ctx.Err() != nil {
			// The broker is shutting down.
			return
		}
		limits := s.limits
		// Until the session has authenticated, a frame may not be large,
		// so that a stranger cannot have much read.
		if !c.authenticated() {
			limits.MaxBytes = min(limits.MaxBytes, s.cfg.PreAuthMaxFrameBytes)
		}
		// The frame's storage is lent for the frame alone: a connection
		// holds none while it has no frame in hand, whatever it sent
		// before.
		received, err := protocol.Receive(netConn, limits)
		if err != nil {
			protocol.Release(received)
			c.closed(err)
			return
		}
		frame := received.Bytes()
		var keep = true
		if c.rawSASL {
			// A bare token is answered in place, and the connection
			// goes on.
			err = c.saslToken(work, frame)
		} else {
			keep, err = c.serve(work, frame)
		}
		protocol.Release(received)
		if err != nil {
			c.closed(err)
			return
		}
		if !keep {
			return
		}
	}
}

// serve answers one request, and says whether to go on with the connection.
// ctx is the connection's: it does not end when the broker shuts down, so
// that the request in hand is finished.
func (c *connection) serve(ctx context.Context, frame []byte) (bool, error) {
	started := time.Now()
	key, version, err := peekHeader(frame)
	if err != nil {
		return false, err
	}
	rt := c.server.routes[kmsg.Key(key)]
	if rt == nil {
		// Kafka closes the connection: there is nothing to answer with.
		return false, fmt.Errorf("%w: %s (%d)", errNoRoute, kmsg.NameForKey(key), key)
	}
	// The request header is written the flexible way from the first
	// version that is. The response header goes with it, but for
	// ApiVersions, whose response header is never flexible (KIP-511): a
	// client that asked in a version the broker does not know reads the
	// answer by that header alone.
	flexible := rt.isFlexible(version)
	h, body, err := parseHeader(frame, flexible)
	if err != nil {
		return false, err
	}
	if rt.key == kmsg.ApiVersions {
		flexible = false
	}
	if !rt.versionOK(version) {
		if rt.key == kmsg.ApiVersions {
			// A client asking for a version the broker does not speak
			// is told so, in the one version every such client reads.
			answer, bad := c.encode(h, flexible, c.server.unsupportedVersions())
			if bad != nil {
				return false, bad
			}
			return c.answer(kmsg.ApiVersions, len(frame), answer, started)
		}
		// Produce and Fetch carry an error per partition at every
		// version, so a request in a version the route does not
		// answer is refused in the version it asked in, as Kafka
		// refuses one, and the connection goes on. What has no such
		// answer closes the connection: there is nothing to answer
		// it with.
		if answer, ok := c.unsupportedAnswer(h, rt, version, body, flexible); ok {
			return c.answer(rt.key, len(frame), answer, started)
		}
		return false, fmt.Errorf("%w: %s", errUnsupported, whyUnsupported(rt, version))
	}
	if !c.admitted(rt.key) {
		return false, errNotAuthenticated
	}
	req := rt.newRequest()
	req.SetVersion(version)
	err = req.ReadFrom(body)
	if err != nil {
		return false, fmt.Errorf("%w: %s version %d: %v", errMalformed, kmsg.NameForKey(key), version, err)
	}
	r := &request{ctx: ctx, conn: c, header: h}
	resp, err := rt.handle(r, req)
	if err != nil {
		return false, err
	}
	if r.suppress {
		// A producer that asks for no answer gets none, and is told
		// of as answered with nothing.
		c.server.requested(rt.key, len(frame), 0, time.Since(started), false)
		return !r.close, nil
	}
	switch resp := resp.(type) {
	case *streamed:
		err = c.stream(rt.key, len(frame), resp, started)
		return err == nil && !r.close, err
	case kmsg.Response:
		answer, bad := c.encode(h, flexible, resp)
		if bad != nil {
			return false, bad
		}
		// A request may say to close the connection once it is answered.
		keep, err := c.answer(rt.key, len(frame), answer, started)
		return keep && !r.close, err
	default:
		return false, fmt.Errorf("kafka: a %s request was answered with a %T", kmsg.NameForKey(int16(rt.key)), resp)
	}
}

// connectionOpened, connectionClosed and requested tell the observer, if
// there is one, what went on.
func (s *Server) connectionOpened() {
	if ob := s.cfg.Observer; ob != nil {
		ob.ConnectionOpened()
	}
}

func (s *Server) connectionClosed() {
	if ob := s.cfg.Observer; ob != nil {
		ob.ConnectionClosed()
	}
}

func (s *Server) requested(key kmsg.Key, requestBytes, responseBytes int, took time.Duration, failed bool) {
	if ob := s.cfg.Observer; ob != nil {
		ob.Request(kmsg.NameForKey(int16(key)), requestBytes, responseBytes, took, failed)
	}
}

// unsupportedVersions is the answer to an ApiVersions request in a version
// the broker does not speak: the error, and the one ApiVersions range there
// is, so that the client knows what it may ask for next (KIP-511).
//
// The answer's body is written in version 0 whatever the version asked in,
// as Kafka writes it: a client that asked in a version the broker does not
// know may not read an answer in it, and reads this one as version 0. Its
// header is never flexible (KIP-511), whatever the request's was.
func (s *Server) unsupportedVersions() kmsg.Response {
	var mine []kmsg.ApiVersionsResponseApiKey
	for _, k := range s.apiKeys {
		if k.ApiKey == int16(kmsg.ApiVersions) {
			mine = append(mine, k)
		}
	}
	return &kmsg.ApiVersionsResponse{ErrorCode: int16(errUnsupportedVersion), ApiKeys: mine}
}

// unsupportedAnswer is the frame of the answer to a Produce or Fetch request
// in a version the route does not answer: every partition in it carries the
// error, and the answer is written in the version the request asked in. The
// second return says whether there was such an answer to give: a request
// whose records do not read, and a producer that waits for no answer, have
// none.
func (c *connection) unsupportedAnswer(h requestHeader, rt *route, version int16, body []byte, flexible bool) (protocol.Frame, bool) {
	req := rt.newRequest()
	req.SetVersion(version)
	if err := req.ReadFrom(body); err != nil {
		return nil, false
	}
	var resp kmsg.Response
	switch q := req.(type) {
	case *kmsg.ProduceRequest:
		if q.Acks == 0 {
			// A producer that asks for no answer gets none, and the
			// connection is closed: there is nothing to tell it with.
			return nil, false
		}
		resp = refusedProduce(q, errUnsupportedVersion, whyUnsupported(rt, version))
	case *kmsg.FetchRequest:
		resp = refusedFetch(q, errUnsupportedVersion, whyUnsupported(rt, version))
	default:
		return nil, false
	}
	resp.SetVersion(version)
	answer, err := c.encode(h, flexible, resp)
	return answer, err == nil
}

// whyUnsupported is what a request in a version the broker does not answer
// is told of it.
func whyUnsupported(rt *route, version int16) string {
	return fmt.Sprintf("%s version %d, where the broker answers %d to %d", kmsg.NameForKey(int16(rt.key)), version, rt.min, rt.max)
}

// encode writes a response as a frame: its length, which WriteFrame fills
// in; its header, flexible or not as the request was; and its body at the
// response's version. The body is written straight into the frame, which
// goes on the connection whole.
func (c *connection) encode(h requestHeader, flexible bool, resp kmsg.Response) (protocol.Frame, error) {
	// The length is only known once the body is written, so the frame
	// grows from behind the room it takes.
	frame := appendResponseHeader(protocol.NewFrame(64), h.correlationID, flexible)
	if frame = protocol.Frame(resp.AppendTo(frame)); frame == nil {
		return nil, fmt.Errorf("%w: a response did not encode", errMalformed)
	}
	return frame, nil
}

// answer sends a response frame, and says whether to go on with the
// connection. The observer is told of the request once its answer has been
// written, or the write has failed.
func (c *connection) answer(key kmsg.Key, requestBytes int, frame protocol.Frame, started time.Time) (bool, error) {
	err := frame.Write(c.conn, c.server.limits)
	c.server.requested(key, requestBytes, len(frame.Bytes()), time.Since(started), err != nil)
	if err != nil {
		return false, err
	}
	return true, nil
}

// streamed is an answer written as it is had, and not whole before a byte of
// it is written: head is what stands between the frame's length and the body,
// and body is the rest, given a piece at a time as the answer goes out (see
// protocol.Body). What the answer holds while it is written is a piece, and
// not all of what the client asked for.
type streamed struct {
	head protocol.Frame
	body protocol.Body
}

// stream writes an answer that is had as it is written. The observer is told
// of the request as answer tells it.
func (c *connection) stream(key kmsg.Key, requestBytes int, s *streamed, started time.Time) error {
	err := s.body.Write(c.conn, s.head.Bytes(), c.server.limits)
	c.server.requested(key, requestBytes, len(s.head.Bytes())+s.body.Size, time.Since(started), err != nil)
	return err
}

// authenticated says whether anyone has authenticated on the connection.
func (c *connection) authenticated() bool {
	_, ok := c.session.Principal()
	return ok
}

// admitted says whether a request of the kind may be served. A connection
// that has not authenticated may only ask about the protocol, and
// authenticate.
func (c *connection) admitted(key kmsg.Key) bool {
	if c.authenticated() {
		return true
	}
	if c.server.cfg.Auth == nil || !c.server.cfg.Auth.Enabled() {
		return true
	}
	return key == kmsg.ApiVersions || key == kmsg.SASLHandshake || key == kmsg.SASLAuthenticate
}

// closed logs why a connection ended, at the level it merits.
func (c *connection) closed(err error) {
	switch {
	case errors.Is(err, io.EOF), errors.Is(err, net.ErrClosed), errors.Is(err, context.Canceled):
		c.log(slog.LevelDebug, "connection closed", err)
	case errors.Is(err, errNotAuthenticated):
		c.log(slog.LevelWarn, "closing a connection that asked before it authenticated", err)
	case errors.As(err, new(*auth.AuthenticationError)):
		// The bare form of the exchange has no way to say what went
		// wrong, and this is it.
		c.log(slog.LevelWarn, "closing a connection that did not authenticate", err)
	case errors.Is(err, protocol.ErrFrameTooLarge):
		c.log(slog.LevelWarn, "closing a connection that sent too large a frame", err)
	case errors.Is(err, errNoRoute), errors.Is(err, errUnsupported), errors.Is(err, errMalformed):
		c.log(slog.LevelInfo, "closing a connection that sent what cannot be answered", err)
	default:
		var netErr net.Error
		var opErr *net.OpError
		switch {
		case errors.As(err, &netErr) && netErr.Timeout():
			c.log(slog.LevelDebug, "closing an idle connection", err)
		case errors.As(err, &opErr):
			c.log(slog.LevelDebug, "connection lost", err)
		default:
			// A request the broker could not serve is its own doing.
			c.log(slog.LevelError, "connection ended", err)
		}
	}
}

// log says something about the connection.
func (c *connection) log(level slog.Level, msg string, err error) {
	if !c.server.log.Enabled(context.Background(), level) {
		return
	}
	attrs := []any{"remote", c.conn.RemoteAddr().String(), "err", err}
	c.server.log.Log(context.Background(), level, msg, attrs...)
}

// request is the request a handler is answering, with what it needs to know
// about where it came from.
type request struct {
	ctx    context.Context
	conn   *connection
	header requestHeader
	// suppress says not to answer the request, which a producer may ask
	// for.
	suppress bool
	// close says to close the connection once the request is answered.
	close bool
}

// ClientID is what the client calls itself, which may be nothing.
func (r *request) ClientID() string {
	if r.header.clientID == nil {
		return ""
	}
	return *r.header.clientID
}

// ClientHost is where the client is, as the connection sees it.
func (r *request) ClientHost() string {
	return r.conn.conn.RemoteAddr().String()
}

// Principal is who authenticated on the connection, if anyone did.
func (r *request) Principal() string {
	principal, _ := r.conn.session.Principal()
	return principal
}
