package auth

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"

	"golang.org/x/crypto/pbkdf2"
)

// The mechanisms the broker speaks.
const (
	// Plain has the client send its password in the clear, for the broker to
	// check.
	Plain = "PLAIN"
	// ScramSHA256 and ScramSHA512 have the client prove it knows the
	// password, without sending it (RFC 5802, RFC 7677).
	ScramSHA256 = "SCRAM-SHA-256"
	ScramSHA512 = "SCRAM-SHA-512"
)

// Mechanisms are every mechanism the broker speaks, in the order they are
// offered.
var Mechanisms = []string{Plain, ScramSHA256, ScramSHA512}

// How many times PBKDF2 runs over a password to make a key of it. Kafka's
// bounds, which its admin clients hold a credential to.
const (
	DefaultIterations = 4096
	MinIterations     = 4096
	MaxIterations     = 16384
)

// errBadCredential reports a credential whose bytes do not read as one.
var errBadCredential = errors.New("auth: malformed credential")

// clientKeyLabel and serverKeyLabel name the two keys a salted password
// derives, as the SCRAM specification has them.
const (
	clientKeyLabel = "Client Key"
	serverKeyLabel = "Server Key"
)

// Credential is a mechanism's record of a user's secret: a salt, how many
// times PBKDF2 ran the password against it, and the two keys the salted
// password derives. The backend stores it as bytes, and does not read it.
//
// PLAIN and SCRAM share the record. PLAIN checks the password a client sends
// against the stored key; SCRAM has the client prove it knows the password
// the keys derive from. The password itself is kept nowhere.
type Credential struct {
	// Mechanism is the one the credential is for: Plain, ScramSHA256 or
	// ScramSHA512. The hash is SHA-256 for the first two and SHA-512 for the
	// last.
	Mechanism string
	// Salt is what made the password's key this user's own.
	Salt []byte
	// Iterations is how many times PBKDF2 ran.
	Iterations int
	// StoredKey is the hash of the client key, which SCRAM checks a
	// client's proof against and PLAIN a password.
	StoredKey []byte
	// ServerKey is what the broker signs its last message of a SCRAM
	// exchange with.
	ServerKey []byte
}

// NewCredential returns the credential for a user's password in the
// mechanism, with a random salt. iterations is how many times PBKDF2 runs;
// zero is DefaultIterations. Kafka's clients hold a credential to
// MinIterations and MaxIterations, and so does this.
func NewCredential(mechanism, password string, iterations int) (Credential, error) {
	newHash, err := hashOf(mechanism)
	if err != nil {
		return Credential{}, err
	}
	if iterations == 0 {
		iterations = DefaultIterations
	}
	if iterations < MinIterations || iterations > MaxIterations {
		return Credential{}, fmt.Errorf("auth: %d PBKDF2 iterations for %s, where a credential takes %d to %d", iterations, mechanism, MinIterations, MaxIterations)
	}
	// The salt is as long as the hash's digest.
	salt := make([]byte, newHash().Size())
	if _, err := rand.Read(salt); err != nil {
		return Credential{}, fmt.Errorf("auth: no salt: %w", err)
	}
	return newCredential(mechanism, password, salt, iterations)
}

// newCredential is NewCredential with the salt given.
func newCredential(mechanism, password string, salt []byte, iterations int) (Credential, error) {
	newHash, err := hashOf(mechanism)
	if err != nil {
		return Credential{}, err
	}
	salted := pbkdf2.Key([]byte(password), salt, iterations, newHash().Size(), newHash)
	clientKey := mac(newHash, salted, []byte(clientKeyLabel))
	return Credential{
		Mechanism:  mechanism,
		Salt:       salt,
		Iterations: iterations,
		StoredKey:  digest(newHash, clientKey),
		ServerKey:  mac(newHash, salted, []byte(serverKeyLabel)),
	}, nil
}

// NewCredentialFromSalted is NewCredential for a password that has already
// been salted, as a Kafka admin client hands one over: it sends the salt and
// the password's key rather than the password, and the broker derives the two
// keys of them. saltedPassword must be as long as the mechanism's digest.
func NewCredentialFromSalted(mechanism string, saltedPassword, salt []byte, iterations int) (Credential, error) {
	newHash, err := hashOf(mechanism)
	if err != nil {
		return Credential{}, err
	}
	if len(saltedPassword) != newHash().Size() {
		return Credential{}, fmt.Errorf("auth: a salted password of %d bytes for %s, whose digest is %d", len(saltedPassword), mechanism, newHash().Size())
	}
	if len(salt) == 0 || iterations < MinIterations || iterations > MaxIterations {
		return Credential{}, fmt.Errorf("auth: a %s credential needs a salt and %d to %d iterations", mechanism, MinIterations, MaxIterations)
	}
	clientKey := mac(newHash, saltedPassword, []byte(clientKeyLabel))
	return Credential{
		Mechanism:  mechanism,
		Salt:       bytes.Clone(salt),
		Iterations: iterations,
		StoredKey:  digest(newHash, clientKey),
		ServerKey:  mac(newHash, saltedPassword, []byte(serverKeyLabel)),
	}, nil
}

// passwordMatches says whether the password is the one the credential was
// made of. It fails when the credential cannot be read as what it says.
func (c Credential) passwordMatches(password string) (bool, error) {
	newHash, size, err := c.hash()
	if err != nil {
		return false, err
	}
	salted := pbkdf2.Key([]byte(password), c.Salt, c.Iterations, size, newHash)
	clientKey := mac(newHash, salted, []byte(clientKeyLabel))
	return hmac.Equal(digest(newHash, clientKey), c.StoredKey), nil
}

// AppendBinary writes the credential as bytes, and implements
// encoding.BinaryAppender: a version, the mechanism, the iterations, the
// salt's length, and the salt and the two keys.
func (c Credential) AppendBinary(dst []byte) ([]byte, error) {
	encoded, err := c.encoded()
	if err != nil {
		return dst, err
	}
	size := sizeOf(c.Mechanism)
	if len(c.StoredKey) != size || len(c.ServerKey) != size || len(c.Salt) == 0 || len(c.Salt) > math.MaxUint8 || c.Iterations < 1 || c.Iterations > math.MaxUint32 {
		return dst, fmt.Errorf("%w: a %s credential with a %d-byte salt, %d iterations and keys of %d and %d bytes", errBadCredential, c.Mechanism, len(c.Salt), c.Iterations, len(c.StoredKey), len(c.ServerKey))
	}
	dst = append(dst, credentialVersion, encoded)
	dst = binary.BigEndian.AppendUint32(dst, uint32(c.Iterations))
	dst = append(dst, byte(len(c.Salt)))
	dst = append(dst, c.Salt...)
	dst = append(dst, c.StoredKey...)
	return append(dst, c.ServerKey...), nil
}

// UnmarshalBinary reads a credential from bytes, and implements
// encoding.BinaryUnmarshaler. It fails with errBadCredential on anything
// that is not a whole credential.
func (c *Credential) UnmarshalBinary(data []byte) error {
	if len(data) < headerLen {
		return fmt.Errorf("%w: %d bytes", errBadCredential, len(data))
	}
	if data[0] != credentialVersion {
		return fmt.Errorf("%w: version %d", errBadCredential, data[0])
	}
	mechanism, err := mechanismOf(data[1])
	if err != nil {
		return err
	}
	iterations := int(binary.BigEndian.Uint32(data[2:]))
	saltLen := int(data[6])
	if iterations < 1 || len(data) != headerLen+saltLen+2*sizeOf(mechanism) {
		return fmt.Errorf("%w: %d bytes for a %s credential with %d iterations", errBadCredential, len(data), mechanism, iterations)
	}
	salt := data[headerLen : headerLen+saltLen]
	keys := data[headerLen+saltLen:]
	*c = Credential{
		Mechanism:  mechanism,
		Salt:       bytes.Clone(salt),
		Iterations: iterations,
		StoredKey:  bytes.Clone(keys[:sizeOf(mechanism)]),
		ServerKey:  bytes.Clone(keys[sizeOf(mechanism):]),
	}
	return nil
}

// The layout of a credential as bytes: a version byte, the mechanism's code,
// four bytes of iterations, and a byte of salt length, then the salt and the keys.
const (
	credentialVersion = 1
	headerLen         = 7

	codePlain       = 1
	codeScramSHA256 = 2
	codeScramSHA512 = 3
)

func (c Credential) encoded() (byte, error) {
	switch c.Mechanism {
	case Plain:
		return codePlain, nil
	case ScramSHA256:
		return codeScramSHA256, nil
	case ScramSHA512:
		return codeScramSHA512, nil
	}
	return 0, fmt.Errorf("%w: a credential of mechanism %q", errBadCredential, c.Mechanism)
}

func mechanismOf(code byte) (string, error) {
	switch code {
	case codePlain:
		return Plain, nil
	case codeScramSHA256:
		return ScramSHA256, nil
	case codeScramSHA512:
		return ScramSHA512, nil
	}
	return "", fmt.Errorf("%w: mechanism code %d", errBadCredential, code)
}

// hash returns the credential's hash function and the size of its digest,
// and fails when the credential says nothing of what its keys should be.
func (c Credential) hash() (func() hash.Hash, int, error) {
	newHash, err := hashOf(c.Mechanism)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: a credential of mechanism %q", errBadCredential, c.Mechanism)
	}
	if len(c.StoredKey) == 0 || len(c.ServerKey) == 0 || len(c.Salt) == 0 || c.Iterations < 1 {
		return nil, 0, fmt.Errorf("%w: a %s credential needs a salt, iterations and two keys", errBadCredential, c.Mechanism)
	}
	return newHash, newHash().Size(), nil
}

// hashOf returns the hash function of a mechanism, and
// ErrUnsupportedMechanism for one the broker does not speak.
func hashOf(mechanism string) (func() hash.Hash, error) {
	switch mechanism {
	case Plain, ScramSHA256:
		return sha256.New, nil
	case ScramSHA512:
		return sha512.New, nil
	}
	return nil, fmt.Errorf("%w: %q", ErrUnsupportedMechanism, mechanism)
}

func sizeOf(mechanism string) int {
	if mechanism == ScramSHA512 {
		return sha512.Size
	}
	return sha256.Size
}

func mac(newHash func() hash.Hash, key, data []byte) []byte {
	m := hmac.New(newHash, key)
	m.Write(data)
	return m.Sum(nil)
}

func digest(newHash func() hash.Hash, data []byte) []byte {
	h := newHash()
	h.Write(data)
	return h.Sum(nil)
}
