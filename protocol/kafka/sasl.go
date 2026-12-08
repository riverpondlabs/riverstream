package kafka

import (
	"context"
	"errors"
	"log/slog"

	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/protocol"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// apiVersionsRequest tells a client what the broker speaks: every request it
// answers, with the versions it answers them in.
func (s *Server) apiVersionsRequest(r *request, q *kmsg.ApiVersionsRequest) (*kmsg.ApiVersionsResponse, error) {
	resp := kmsg.NewApiVersionsResponse()
	resp.ApiKeys = s.apiKeys
	return &resp, nil
}

// saslHandshake starts an authentication, in the mechanism a client names.
//
// The exchange that follows is carried in SASLAuthenticate requests from
// version 1 of the protocol. In version 0 it is carried in bare packets,
// which is all the connection speaks until the authentication is over.
//
// A client that is already authenticated may authenticate again, which takes
// the connection over once it is done.
func (s *Server) saslHandshake(r *request, q *kmsg.SASLHandshakeRequest) (*kmsg.SASLHandshakeResponse, error) {
	resp := kmsg.NewSASLHandshakeResponse()
	var mechanisms []string
	if s.cfg.Auth != nil {
		mechanisms = s.cfg.Auth.Mechanisms()
	}
	if len(mechanisms) == 0 {
		// There is nothing to authenticate against, and so no
		// mechanism to name.
		resp.ErrorCode = int16(errIllegalSASLState)
		return &resp, nil
	}
	exchange, err := s.cfg.Auth.Begin(q.Mechanism)
	if err != nil {
		// A mechanism the broker does not speak is refused with the ones
		// it does, and the connection is closed once that is said, as it
		// is at Kafka.
		resp.ErrorCode, resp.SupportedMechanisms = int16(errUnsupportedSASL), mechanisms
		r.close = true
		return &resp, nil //nolint:nilerr // the error is the answer's code
	}
	r.conn.exchange, r.conn.rawSASL = exchange, q.Version == 0
	return &resp, nil
}

// saslAuthenticate carries one token of an authentication.
func (s *Server) saslAuthenticate(r *request, q *kmsg.SASLAuthenticateRequest) (*kmsg.SASLAuthenticateResponse, error) {
	c := r.conn
	if c.exchange == nil {
		// Nothing is being authenticated: the listener does not insist
		// on it, or no handshake started one.
		return &kmsg.SASLAuthenticateResponse{ErrorCode: int16(errIllegalSASLState)}, nil
	}
	reply, err := c.authenticate(r.ctx, q.SASLAuthBytes)
	if err != nil {
		return c.failure(err), nil
	}
	return &kmsg.SASLAuthenticateResponse{SASLAuthBytes: reply}, nil
}

// saslToken takes one bare token, as SASL version 0 sends them, and answers
// with one when the mechanism has one.
func (c *connection) saslToken(ctx context.Context, token []byte) error {
	if c.exchange == nil {
		return errMalformed
	}
	reply, err := c.authenticate(ctx, token)
	if err != nil {
		// The bare protocol has no way to say what went wrong. The
		// connection is closed, which says that something did.
		return err
	}
	if len(reply) == 0 {
		return nil
	}
	return protocol.Framed(reply).Write(c.conn, c.server.limits)
}

// authenticate takes the client's token in the exchange in progress, and
// returns the broker's. An exchange that is over, well or not, is no longer
// in progress; one that ended well has authenticated the session.
func (c *connection) authenticate(ctx context.Context, token []byte) ([]byte, error) {
	reply, done, err := c.exchange.Step(ctx, token)
	if done && err == nil {
		c.session.Authenticate(c.exchange.Principal())
	}
	if done || err != nil {
		c.exchange, c.rawSASL = nil, false
	}
	return reply, err
}

// failure is the answer to a token that ended an exchange badly. What the
// client got wrong is said to it; anything else is the broker's, and is
// logged.
func (c *connection) failure(err error) *kmsg.SASLAuthenticateResponse {
	why := "Authentication failed"
	var rejected *auth.AuthenticationError
	if errors.As(err, &rejected) {
		why += ": " + rejected.Reason
	} else {
		c.log(slog.LevelError, "an authentication could not be checked", err)
	}
	return &kmsg.SASLAuthenticateResponse{ErrorCode: int16(errSASLFailed), ErrorMessage: &why}
}
