package auth

import (
	"context"
	stderrors "errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// Config is how an authenticator is made.
type Config struct {
	// Mechanisms are the ones offered to clients, by the names in this
	// package: Plain, ScramSHA256 and ScramSHA512. None means every one.
	Mechanisms []string
	// Credentials holds the users' credentials. An authenticator cannot be
	// made without them.
	Credentials store.PrincipalStore
	// FailureDelay is how long a failed authentication waits before it is
	// answered, so that guessing a password is slow to do. The default is
	// 100 milliseconds, which is Kafka's.
	FailureDelay time.Duration
}

// defaultFailureDelay is the pause before a failure is answered when the
// config names none.
const defaultFailureDelay = 100 * time.Millisecond

// authenticator is the Authenticator New makes: it speaks the mechanisms it
// was made with, and checks every client against the credentials.
type authenticator struct {
	mechanisms map[string]bool
	creds      store.PrincipalStore
	delay      time.Duration
	// decoys returns the stand-in credentials for users there are none of,
	// made the first time one is wanted.
	decoys func() map[string]Credential
}

// New returns an authenticator over the credentials. It fails for a
// mechanism the package does not speak, for none at all, and for no
// credentials to check against.
func New(cfg Config) (Authenticator, error) {
	if cfg.Credentials == nil {
		return nil, stderrors.New("auth: New needs credentials to check clients against")
	}
	offered := cfg.Mechanisms
	if len(offered) == 0 {
		offered = Mechanisms
	}
	mechanisms := make(map[string]bool, len(offered))
	for _, m := range offered {
		if !slices.Contains(Mechanisms, m) {
			return nil, fmt.Errorf("auth: no mechanism %q, where the broker speaks %q", m, Mechanisms)
		}
		mechanisms[m] = true
	}
	delay := cfg.FailureDelay
	if delay == 0 {
		delay = defaultFailureDelay
	}
	a := &authenticator{mechanisms: mechanisms, creds: cfg.Credentials, delay: delay}
	a.decoys = sync.OnceValue(func() map[string]Credential {
		made := map[string]Credential{}
		for _, m := range []string{Plain, ScramSHA512} {
			// The stand-in needs a password like any credential. It
			// is nobody's: it is never matched, only checked against.
			cred, err := newCredential(m, decoyPassword, []byte(decoySalt), DefaultIterations)
			if err != nil {
				panic(err) // the mechanism and the salt are the package's own
			}
			made[m] = cred
		}
		return made
	})
	return a, nil
}

// The stand-in credential's password and salt, fixed so that every stand-in
// is the same.
const (
	decoyPassword = "riverstream-decoy"
	decoySalt     = "riverstream-decoy-salt-0001"
)

// Enabled says the listener insists on authentication: an authenticator is
// made to check clients, and does.
func (a *authenticator) Enabled() bool { return true }

// Mechanisms are the ones offered, in the order they were asked for.
func (a *authenticator) Mechanisms() []string {
	var out []string
	for _, m := range Mechanisms {
		if a.mechanisms[m] {
			out = append(out, m)
		}
	}
	return out
}

// Begin starts an exchange for the mechanism.
func (a *authenticator) Begin(mechanism string) (Exchange, error) {
	if !a.mechanisms[mechanism] {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedMechanism, mechanism)
	}
	switch mechanism {
	case Plain:
		return &plainExchange{exchange: exchange{auth: a}}, nil
	case ScramSHA256, ScramSHA512:
		return &scramExchange{exchange: exchange{auth: a}, mechanism: mechanism}, nil
	}
	return nil, fmt.Errorf("%w: %q", ErrUnsupportedMechanism, mechanism)
}

// decoy is the stand-in credential for the mechanism's hash.
func (a *authenticator) decoy(mechanism string) Credential {
	if mechanism == ScramSHA512 {
		return a.decoys()[ScramSHA512]
	}
	return a.decoys()[Plain]
}

// exchange is what the mechanisms share: who the authenticator is, the user
// once there is one, and the way a failure is answered.
type exchange struct {
	auth *authenticator
	// user is who authenticated, once one has.
	user string
}

// Principal is who authenticated.
func (e *exchange) Principal() string { return e.user }

// fail is how a client that did not authenticate is answered: with the
// reason, which is for the client, after the pause that makes guessing slow.
func (e *exchange) fail(reason string) error {
	time.Sleep(e.auth.delay)
	return &AuthenticationError{Reason: reason}
}

// credential is the user's credential for the mechanism, and whether there
// is one. A user without one gets a stand-in, so that the work done and the
// time taken are the same for a name that is not registered as for a wrong
// password: nothing tells one from the other.
//
// It fails for a credential that cannot be read, which is the broker's doing
// and not the client's.
func (e *exchange) credential(ctx context.Context, mechanism, user string) (Credential, bool, error) {
	record, err := e.auth.creds.GetPrincipal(ctx, user, mechanism)
	if stderrors.Is(err, errors.UnknownPrincipal) {
		return e.auth.decoy(mechanism), false, nil
	}
	if err != nil {
		return Credential{}, false, fmt.Errorf("auth: reading the credential of %q: %w", user, err)
	}
	var cred Credential
	if err := cred.UnmarshalBinary(record.Credential); err != nil {
		return Credential{}, false, fmt.Errorf("auth: the credential of %q: %w", user, err)
	}
	if cred.Mechanism != mechanism {
		return Credential{}, false, fmt.Errorf("auth: the credential of %q is for %s, where it is kept as %s", user, cred.Mechanism, mechanism)
	}
	return cred, true, nil
}
