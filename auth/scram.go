package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"
)

// nonceBytes is how many random bytes the broker adds to the client's nonce.
const nonceBytes = 24

// scramExchange is SCRAM (RFC 5802) with SHA-256 or SHA-512 as its hash
// (RFC 7677). The client and the broker exchange nonces and the broker hands
// over the salt of the user's credential; the client then proves it knows the
// password by signing the exchange with a key of it, and the broker answers
// with a signature of its own, which proves it holds a key of the password
// too. The password itself crosses the wire never.
//
// The client goes first. Its first message is answered with the broker's,
// and its last with the signature.
type scramExchange struct {
	exchange
	mechanism string
	// step is how many of the client's messages have been taken.
	step int
	// clientFirstBare and brokerFirst are what the client's signature is
	// over, with its last message; the broker's is over the same.
	clientFirstBare, brokerFirst string
	// nonce is the client's nonce with the broker's after it, which the
	// client is to give back.
	nonce string
	// binding is the start of the client's first message before the bare
	// part, which the client is to give back encoded.
	binding string
	// name is the user as its first message names it, which is who
	// authenticates if the last message proves it.
	name string
	// known says whether the user has a credential. Without one the
	// exchange goes on to the last step all the same, where it fails.
	known     bool
	storedKey []byte
	serverKey []byte
}

// Step takes the client's next message and returns the broker's. done says
// the exchange is over, and whether well is in the error.
func (e *scramExchange) Step(ctx context.Context, token []byte) ([]byte, bool, error) {
	switch e.step {
	case 0:
		e.step = 1
		reply, err := e.serverFirst(ctx, token)
		return reply, err != nil, err
	case 1:
		e.step = 2
		reply, err := e.finish(token)
		return reply, true, err
	}
	return nil, true, e.fail("the exchange is over")
}

// serverFirst answers the client's first message, which names the user and
// carries a nonce, with the nonce completed and the salt to hash the
// password with.
func (e *scramExchange) serverFirst(ctx context.Context, token []byte) ([]byte, error) {
	// The message starts with a gs2 header: "n,," for no channel binding,
	// "y,," for a client that could bind but sees the broker does not, or
	// "p=<name>," for a binding the client insists on.
	message := string(token)
	var bare string
	switch {
	case strings.HasPrefix(message, "n,,"), strings.HasPrefix(message, "y,,"):
		e.binding, bare = message[:3], message[3:]
	case strings.HasPrefix(message, "p="):
		return nil, e.fail("channel binding is not supported")
	}
	if e.binding == "" {
		return nil, e.fail("the first message does not start as SCRAM has it")
	}
	attrs, err := attributesOf(bare)
	if err != nil {
		return nil, e.fail(err.Error())
	}
	if _, ext := attrs["m"]; ext {
		return nil, e.fail("a mandatory extension is not supported")
	}
	name, named := attrs["n"]
	nonce, carries := attrs["r"]
	if !named || !carries || nonce == "" {
		return nil, e.fail("the first message names no user or carries no nonce")
	}
	user, err := saslName(name)
	if err != nil {
		return nil, e.fail(err.Error())
	}
	cred, known, err := e.credential(ctx, e.mechanism, user)
	if err != nil {
		return nil, err
	}
	e.name, e.known, e.storedKey, e.serverKey = user, known, cred.StoredKey, cred.ServerKey

	// The broker's part of the nonce is random, and as printable as the
	// client's.
	added := make([]byte, nonceBytes)
	if _, err := rand.Read(added); err != nil {
		return nil, fmt.Errorf("auth: no nonce: %w", err)
	}
	e.nonce = nonce + base64.RawStdEncoding.EncodeToString(added)
	e.clientFirstBare, e.brokerFirst = bare, "r="+e.nonce+",s="+base64.StdEncoding.EncodeToString(cred.Salt)+",i="+strconv.Itoa(cred.Iterations)
	return []byte(e.brokerFirst), nil
}

// finish takes the client's last message, with its proof, checks the proof,
// and answers with the broker's signature.
func (e *scramExchange) finish(token []byte) ([]byte, error) {
	message := string(token)
	// The proof is the last attribute, after all that it is a signature of.
	// Base64 holds no comma, so the separator is found only once.
	withoutProof, proof, ok := strings.Cut(message, ",p=")
	if !ok {
		return nil, e.fail("the last message carries no proof")
	}
	attrs, err := attributesOf(withoutProof)
	if err != nil {
		return nil, e.fail(err.Error())
	}
	if binding, bad := decodeBase64(attrs["c"]); bad != nil || string(binding) != e.binding {
		return nil, e.fail("the channel binding given back is not the one the exchange started with")
	}
	if attrs["r"] != e.nonce {
		return nil, e.fail("the nonce given back is not the one the exchange was given")
	}
	if attrs["a"] != "" {
		return nil, e.fail("an authorization identity is not supported")
	}
	signed, err := decodeBase64(proof)
	if err != nil {
		return nil, e.fail("the proof is not base64")
	}

	newHash, err := hashOf(e.mechanism)
	if err != nil {
		return nil, err
	}
	// Both signatures are over the whole exchange, in the order it went.
	exchanged := []byte(e.clientFirstBare + "," + e.brokerFirst + "," + withoutProof)
	clientSignature := mac(newHash, e.storedKey, exchanged)
	if len(signed) != len(clientSignature) {
		return nil, e.fail("Invalid username or password")
	}
	// The proof is the client key under the signature: undoing it gives
	// the key back, whose hash is what the credential stores.
	clientKey := make([]byte, len(signed))
	for i := range signed {
		clientKey[i] = signed[i] ^ clientSignature[i]
	}
	if !e.known || !hmac.Equal(digest(newHash, clientKey), e.storedKey) {
		return nil, e.fail("Invalid username or password")
	}
	e.user = e.name
	return []byte("v=" + base64.StdEncoding.EncodeToString(mac(newHash, e.serverKey, exchanged))), nil
}

// attributesOf splits a SCRAM message into its attributes, each a letter, an
// equals sign and a value with no comma in it.
func attributesOf(message string) (map[string]string, error) {
	attrs := make(map[string]string)
	for _, part := range strings.Split(message, ",") {
		if len(part) < 3 || part[1] != '=' {
			return nil, fmt.Errorf("%q is not an attribute", part)
		}
		name := part[:1]
		if _, dup := attrs[name]; dup {
			return nil, fmt.Errorf("the attribute %q is given twice", name)
		}
		attrs[name] = part[2:]
	}
	return attrs, nil
}

// saslName is the name as the client wrote it, with its commas and equals
// signs let out of their escaping (RFC 5802).
func saslName(name string) (string, error) {
	if !utf8.ValidString(name) {
		return "", errors.New("the user's name is not UTF-8")
	}
	var out strings.Builder
	for i := 0; i < len(name); i++ {
		if name[i] != '=' {
			out.WriteByte(name[i])
			continue
		}
		if i+2 >= len(name) {
			return "", errors.New("the user's name ends in a half escape")
		}
		switch name[i+1 : i+3] {
		case "2C":
			out.WriteByte(',')
		case "3D":
			out.WriteByte('=')
		default:
			return "", errors.New("the user's name has an escape that is not one")
		}
		i += 2
	}
	return out.String(), nil
}

// decodeBase64 reads base64 with or without padding, as clients write both.
func decodeBase64(s string) ([]byte, error) {
	out, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return base64.RawStdEncoding.DecodeString(s)
	}
	return out, nil
}
