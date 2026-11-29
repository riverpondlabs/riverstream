package auth

import (
	"bytes"
	"context"
)

// nul ends each of the three parts of a PLAIN token.
var nul = []byte{0}

// plainExchange is PLAIN (RFC 4616). The client sends one token, in the
// clear: the authorization identity, its name and its password, each ended
// by a NUL. The broker checks the password against the user's credential.
type plainExchange struct {
	exchange
	// done says the one token has been taken, well or not.
	done bool
}

// Step takes the token, which is the whole exchange.
func (e *plainExchange) Step(ctx context.Context, token []byte) ([]byte, bool, error) {
	if e.done {
		return nil, true, e.fail("the exchange is over")
	}
	e.done = true
	parts := bytes.SplitN(token, nul, 3)
	if len(parts) != 3 {
		return nil, true, e.fail("the token is not an authorization identity, a user and a password")
	}
	user, password := string(parts[1]), string(parts[2])
	cred, known, err := e.credential(ctx, Plain, user)
	if err != nil {
		return nil, true, err
	}
	matches, err := cred.passwordMatches(password)
	if err != nil {
		return nil, true, err
	}
	if !known || !matches {
		return nil, true, e.fail("Invalid username or password")
	}
	e.user = user
	return nil, true, nil
}
