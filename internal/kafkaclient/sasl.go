package kafkaclient

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kmsg"
	"golang.org/x/crypto/pbkdf2"
)

// Credentials are what a client authenticates with: a SASL mechanism, and
// the user's name and password.
type Credentials struct {
	Mechanism string
	User      string
	Password  string
}

// The mechanisms Authenticate speaks.
const (
	MechanismPlain       = "PLAIN"
	MechanismSCRAMSHA256 = "SCRAM-SHA-256"
	MechanismSCRAMSHA512 = "SCRAM-SHA-512"
)

// ErrAuthenticationFailed reports that the broker refused the credentials,
// or failed to prove that it holds a key of the password.
var ErrAuthenticationFailed = errors.New("kafkaclient: authentication failed")

// Authenticate authenticates the connection with the credentials, as Kafka
// has it: a handshake naming the mechanism, and then the exchange of tokens
// in SASLAuthenticate requests. It is called before any other request on
// the connection.
func (c *Client) Authenticate(ctx context.Context, creds Credentials) error {
	handshake := &kmsg.SASLHandshakeRequest{Version: 1, Mechanism: creds.Mechanism}
	resp, err := c.Request(ctx, handshake)
	if err != nil {
		return err
	}
	offered, ok := resp.(*kmsg.SASLHandshakeResponse)
	if !ok {
		return fmt.Errorf("kafkaclient: the handshake was answered as %T", resp)
	}
	switch offered.ErrorCode {
	case 33:
		return fmt.Errorf("%w: the broker speaks %v, and not %s", ErrAuthenticationFailed, offered.SupportedMechanisms, creds.Mechanism)
	case 0:
	default:
		return refused(offered.ErrorCode, nil)
	}
	// exchange hands the broker one token and returns its answer.
	exchange := func(token []byte) (*kmsg.SASLAuthenticateResponse, error) {
		resp, err := c.Request(ctx, &kmsg.SASLAuthenticateRequest{Version: 2, SASLAuthBytes: token})
		if err != nil {
			return nil, err
		}
		answer, ok := resp.(*kmsg.SASLAuthenticateResponse)
		if !ok {
			return nil, fmt.Errorf("kafkaclient: the exchange was answered as %T", resp)
		}
		if answer.ErrorCode != 0 {
			return nil, refused(answer.ErrorCode, answer.ErrorMessage)
		}
		return answer, nil
	}

	switch creds.Mechanism {
	case MechanismPlain:
		// The one token is the authorization identity, the user and the
		// password, each ended by a NUL.
		_, err := exchange([]byte("\x00" + creds.User + "\x00" + creds.Password))
		return err
	case MechanismSCRAMSHA256, MechanismSCRAMSHA512:
		newHash := sha256.New
		if creds.Mechanism == MechanismSCRAMSHA512 {
			newHash = sha512.New
		}
		scram := &scramClient{newHash: newHash, user: creds.User, password: creds.Password}
		first, err := exchange(scram.first())
		if err != nil {
			return err
		}
		last, err := scram.last(first.SASLAuthBytes)
		if err != nil {
			return fmt.Errorf("%w: the broker's first message: %v", ErrAuthenticationFailed, err)
		}
		signed, err := exchange(last)
		if err != nil {
			return err
		}
		if err := scram.verify(signed.SASLAuthBytes); err != nil {
			return fmt.Errorf("%w: the broker's last message: %v", ErrAuthenticationFailed, err)
		}
		return nil
	}
	return fmt.Errorf("kafkaclient: no mechanism %q, where %s, %s and %s are spoken", creds.Mechanism, MechanismPlain, MechanismSCRAMSHA256, MechanismSCRAMSHA512)
}

// refused is a failure the broker said of the credentials, with what it said.
func refused(code int16, message *string) error {
	if message == nil {
		return fmt.Errorf("%w: error %d", ErrAuthenticationFailed, code)
	}
	return fmt.Errorf("%w: %s", ErrAuthenticationFailed, *message)
}

// The labels SCRAM names its keys by, as the specification has them.
const (
	clientKeyLabel = "Client Key"
	serverKeyLabel = "Server Key"
)

// scramClient is the client's side of SCRAM (RFC 5802). It starts the
// exchange with a nonce, and proves it knows the password by signing the
// exchange with a key of it. It then checks the broker's signature, which
// only a broker holding a key of the password can have made.
type scramClient struct {
	newHash        func() hash.Hash
	user, password string
	// nonce is the client's, and bare its first message without the
	// header.
	nonce, bare string
	// exchanged is the exchange as both sides sign it: the client's
	// first message, the broker's, and the client's last without its
	// proof.
	exchanged string
	storedKey []byte
	serverKey []byte
}

// first is the client's first message: no channel binding, the name with its
// commas and equals signs escaped, and a random nonce.
func (c *scramClient) first() []byte {
	added := make([]byte, 18)
	if _, err := rand.Read(added); err != nil {
		panic(err) // crypto/rand.Read cannot fail
	}
	c.nonce = base64.RawStdEncoding.EncodeToString(added)
	name := strings.NewReplacer("=", "=3D", ",", "=2C").Replace(c.user)
	c.bare = "n=" + name + ",r=" + c.nonce
	return []byte("n,," + c.bare)
}

// last takes the broker's first message, with the nonce completed and the
// salt of the user's credential, and returns the client's last, with its
// proof of the password.
func (c *scramClient) last(brokerFirst []byte) ([]byte, error) {
	attrs := map[string]string{}
	for _, part := range strings.Split(string(brokerFirst), ",") {
		if len(part) < 3 || part[1] != '=' {
			return nil, fmt.Errorf("%q is not SCRAM's", brokerFirst)
		}
		attrs[part[:1]] = part[2:]
	}
	nonce, saltB64, runs := attrs["r"], attrs["s"], attrs["i"]
	if !strings.HasPrefix(nonce, c.nonce) || len(nonce) <= len(c.nonce) {
		return nil, errors.New("the nonce does not continue the client's")
	}
	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return nil, fmt.Errorf("the salt %q: %v", saltB64, err)
	}
	iterations, err := strconv.Atoi(runs)
	if err != nil || iterations < 1 {
		return nil, fmt.Errorf("the iteration count %q", runs)
	}
	salted := pbkdf2.Key([]byte(c.password), salt, iterations, c.newHash().Size(), c.newHash)
	clientKey := c.mac(salted, []byte(clientKeyLabel))
	c.storedKey, c.serverKey = c.digest(clientKey), c.mac(salted, []byte(serverKeyLabel))
	withoutProof := "c=biws,r=" + nonce
	c.exchanged = c.bare + "," + string(brokerFirst) + "," + withoutProof
	signature := c.mac(c.storedKey, []byte(c.exchanged))
	proof := make([]byte, len(clientKey))
	for i := range proof {
		proof[i] = clientKey[i] ^ signature[i]
	}
	return []byte(withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)), nil
}

// verify checks the broker's last message against its signature of the
// exchange.
func (c *scramClient) verify(brokerLast []byte) error {
	if c.exchanged == "" {
		return errors.New("the exchange never reached its last message")
	}
	want := "v=" + base64.StdEncoding.EncodeToString(c.mac(c.serverKey, []byte(c.exchanged)))
	if string(brokerLast) != want {
		return errors.New("its signature is not one of the password's key")
	}
	return nil
}

func (c *scramClient) mac(key, data []byte) []byte {
	m := hmac.New(c.newHash, key)
	m.Write(data)
	return m.Sum(nil)
}

func (c *scramClient) digest(data []byte) []byte {
	h := c.newHash()
	h.Write(data)
	return h.Sum(nil)
}
