// Package auth authenticates the principals that connect to the broker.
//
// Authentication is SASL, as Kafka speaks it: a client names a mechanism,
// and then exchanges tokens with the broker until the broker has checked
// who the client is or has given up. The exchange itself is the mechanism's
// own, and is the same whatever protocol carries it.
package auth

import (
	"context"

	"github.com/riverpondlabs/riverstream/protocol"
)

// Authenticator authenticates the clients of a listener. It is safe for
// concurrent use: every connection gets an exchange of its own.
type Authenticator interface {
	// Enabled says whether the listener insists on authentication. Until
	// a session authenticates, a protocol lets it do little.
	Enabled() bool
	// Mechanisms are the SASL mechanisms offered, such as "PLAIN" and
	// "SCRAM-SHA-256".
	Mechanisms() []string
	// Begin starts an exchange for the mechanism. It fails with
	// ErrUnsupportedMechanism for one the authenticator does not offer.
	Begin(mechanism string) (Exchange, error)
}

// Exchange is one connection's authentication. Its steps are called one
// after another, in step with the client's tokens.
type Exchange interface {
	// Step takes the client's token and returns the broker's. done says
	// the exchange is over, and whether it ended well is in the error:
	// a failure is an *AuthenticationError, saying what the client got
	// wrong.
	Step(ctx context.Context, token []byte) (reply []byte, done bool, err error)
	// Principal is who authenticated. It is meaningful only once Step has
	// said done with no error.
	Principal() string
}

// AuthenticationError says why the client did not authenticate. Its message
// is for the client, and a protocol hands it on as it is.
type AuthenticationError struct {
	// Reason is what the client got wrong.
	Reason string
}

func (e *AuthenticationError) Error() string {
	return "authentication failed: " + e.Reason
}

// ErrUnsupportedMechanism reports a mechanism the authenticator does not
// offer.
var ErrUnsupportedMechanism = &AuthenticationError{Reason: "Unsupported SASL mechanism"}

// Complete authenticates the session for the principal of an exchange that
// ended well.
func Complete(session *protocol.Session, exchange Exchange) {
	session.Authenticate(exchange.Principal())
}
