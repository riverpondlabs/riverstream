package auth

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
	"golang.org/x/crypto/pbkdf2"
)

// newAuthenticator returns an authenticator over an empty in-memory
// credential store, which answers failures at once, and the store to fill.
func newAuthenticator(t *testing.T, mechanisms ...string) (Authenticator, store.PrincipalStore) {
	t.Helper()
	creds := mem.New()
	a, err := New(Config{Credentials: creds, Mechanisms: mechanisms})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a, creds
}

// give gives a user a credential for the password, and fails the test if it
// cannot be stored.
func give(t *testing.T, creds store.PrincipalStore, mechanism, name, password string) Credential {
	t.Helper()
	cred, err := NewCredential(mechanism, password, 0)
	if err != nil {
		t.Fatalf("NewCredential: %v", err)
	}
	raw, err := cred.AppendBinary(nil)
	if err != nil {
		t.Fatalf("AppendBinary: %v", err)
	}
	if err := creds.UpsertPrincipal(context.Background(), store.PrincipalCredential{Name: name, Mechanism: mechanism, Credential: raw}); err != nil {
		t.Fatalf("UpsertPrincipal: %v", err)
	}
	return cred
}

// rejected says whether the error is the client's, with the reason.
func rejected(err error, reason string) bool {
	var e *AuthenticationError
	return errors.As(err, &e) && e.Reason == reason
}

func TestCredentialRoundTrip(t *testing.T) {
	for _, mechanism := range Mechanisms {
		cred, err := NewCredential(mechanism, "open-sesame", 0)
		if err != nil {
			t.Fatalf("%s: NewCredential: %v", mechanism, err)
		}
		raw, err := cred.AppendBinary(nil)
		if err != nil {
			t.Fatalf("%s: AppendBinary: %v", mechanism, err)
		}
		var back Credential
		if err := back.UnmarshalBinary(raw); err != nil {
			t.Fatalf("%s: UnmarshalBinary: %v", mechanism, err)
		}
		if back.Mechanism != mechanism || back.Iterations != DefaultIterations || !bytes.Equal(back.Salt, cred.Salt) || !bytes.Equal(back.StoredKey, cred.StoredKey) || !bytes.Equal(back.ServerKey, cred.ServerKey) {
			t.Errorf("%s: the credential came back as %+v", mechanism, back)
		}
		// The record holds the password nowhere, and its salt is as
		// long as the hash's digest.
		if bytes.Contains(raw, []byte("open-sesame")) || len(cred.Salt) != len(cred.StoredKey) {
			t.Errorf("%s: the record is % x", mechanism, raw)
		}
		// What it holds is what the password derives: two credentials
		// of one password differ by their salts.
		other, _ := NewCredential(mechanism, "open-sesame", 0)
		if bytes.Equal(other.StoredKey, cred.StoredKey) || bytes.Equal(other.Salt, cred.Salt) {
			t.Errorf("%s: two credentials of one password are the same", mechanism)
		}
	}
}

func TestCredentialChecksThePassword(t *testing.T) {
	for _, mechanism := range Mechanisms {
		cred, _ := NewCredential(mechanism, "open-sesame", 0)
		for password, want := range map[string]bool{"open-sesame": true, "open-sesam": false, "": false, "open\x00sesame": false} {
			got, err := cred.passwordMatches(password)
			if err != nil || got != want {
				t.Errorf("%s: %q matches %t, %v; want %t", mechanism, password, got, err, want)
			}
		}
	}
}

func TestCredentialSharesItsKeys(t *testing.T) {
	// PLAIN and SCRAM-SHA-256 hash the same way, so one password and one
	// salt give them the same keys: a user may be let in by either.
	plain, _ := newCredential(Plain, "open-sesame", []byte("salt"), DefaultIterations)
	scram, _ := newCredential(ScramSHA256, "open-sesame", []byte("salt"), DefaultIterations)
	if !bytes.Equal(plain.StoredKey, scram.StoredKey) || !bytes.Equal(plain.ServerKey, scram.ServerKey) {
		t.Error("PLAIN and SCRAM-SHA-256 derive different keys from one password")
	}
	stronger, _ := newCredential(ScramSHA512, "open-sesame", []byte("salt"), DefaultIterations)
	if bytes.Equal(stronger.StoredKey, plain.StoredKey) {
		t.Error("SCRAM-SHA-512 derives the key SHA-256 does")
	}
}

func TestCredentialIsRefusedWhatItCannotBe(t *testing.T) {
	if _, err := NewCredential("SCRAM-SHA-1", "x", 0); !errors.Is(err, ErrUnsupportedMechanism) {
		t.Errorf("a mechanism the broker does not speak: %v", err)
	}
	for _, iterations := range []int{-1, 1, MinIterations - 1, MaxIterations + 1} {
		if _, err := NewCredential(Plain, "x", iterations); err == nil {
			t.Errorf("%d iterations were taken", iterations)
		}
	}
	var empty Credential
	if _, err := empty.AppendBinary(nil); !errors.Is(err, errBadCredential) {
		t.Errorf("an empty credential encodes: %v", err)
	}
	cred, _ := NewCredential(Plain, "x", 0)
	cred.StoredKey = cred.StoredKey[:10]
	if _, err := cred.AppendBinary(nil); !errors.Is(err, errBadCredential) {
		t.Errorf("a credential with a short key encodes: %v", err)
	}
}

func TestCredentialBytesAreReadStrictly(t *testing.T) {
	cred, _ := NewCredential(ScramSHA512, "open-sesame", 8192)
	raw, _ := cred.AppendBinary(nil)
	if raw[0] != credentialVersion || raw[1] != codeScramSHA512 || binary.BigEndian.Uint32(raw[2:]) != 8192 || int(raw[6]) != len(cred.Salt) {
		t.Errorf("the record's head is % x", raw[:7])
	}
	for name, bad := range map[string][]byte{
		"nothing":          nil,
		"less than a head": raw[:6],
		"another version":  append([]byte{credentialVersion + 1}, raw[1:]...),
		"another code":     append([]byte{credentialVersion, 9}, raw[2:]...),
		"a cut record":     raw[:len(raw)-1],
		"a long record":    append(bytes.Clone(raw), 0),
	} {
		var back Credential
		if err := back.UnmarshalBinary(bad); !errors.Is(err, errBadCredential) {
			t.Errorf("%s: err = %v, want errBadCredential", name, err)
		}
	}
	// A record of no iterations is not one either, for all that it is the
	// right length.
	zero := bytes.Clone(raw)
	binary.BigEndian.PutUint32(zero[2:], 0)
	var back Credential
	if err := back.UnmarshalBinary(zero); !errors.Is(err, errBadCredential) {
		t.Errorf("a record of no iterations: %v", err)
	}
	// What is read shares nothing with the bytes it was read from.
	if err := back.UnmarshalBinary(raw); err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if !bytes.Equal(back.ServerKey, cred.ServerKey) {
		t.Error("the key read changed with the bytes it was read from")
	}
}

func TestPlain(t *testing.T) {
	a, creds := newAuthenticator(t)
	give(t, creds, Plain, "alice", "open-sesame")
	give(t, creds, Plain, "bob", "pass\x00word")
	authenticate := func(token string) (Exchange, []byte, bool, error) {
		x, err := a.Begin(Plain)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		reply, done, err := x.Step(context.Background(), []byte(token))
		return x, reply, done, err
	}
	// The token is the authorization identity, the user and the password.
	// The first is not looked at, and the password may hold a NUL.
	for token, want := range map[string]string{
		"\x00alice\x00open-sesame":         "alice",
		"somebody\x00alice\x00open-sesame": "alice",
		"\x00bob\x00pass\x00word":          "bob",
	} {
		x, reply, done, err := authenticate(token)
		if err != nil || !done || reply != nil || x.Principal() != want {
			t.Errorf("%q: reply %q, done %t, principal %q, err %v; want %q let in", token, reply, done, x.Principal(), err, want)
		}
	}
	for name, c := range map[string]struct {
		token, reason string
	}{
		"a wrong password":             {"\x00alice\x00let-me-in", "Invalid username or password"},
		"a user there is not":          {"\x00nobody\x00open-sesame", "Invalid username or password"},
		"no user":                      {"\x00\x00open-sesame", "Invalid username or password"},
		"no password":                  {"\x00alice\x00", "Invalid username or password"},
		"two parts":                    {"alice\x00open-sesame", "the token is not an authorization identity, a user and a password"},
		"nothing":                      {"", "the token is not an authorization identity, a user and a password"},
		"two NULs and nothing between": {"\x00\x00", "Invalid username or password"},
	} {
		x, reply, done, err := authenticate(c.token)
		if !rejected(err, c.reason) || !done || reply != nil || x.Principal() != "" {
			t.Errorf("%s: reply %q, done %t, principal %q, err %v; want the client refused with %q", name, reply, done, x.Principal(), err, c.reason)
		}
	}
	// The exchange is over once and for all.
	x, _, _, _ := authenticate("\x00alice\x00open-sesame")
	if _, _, err := x.Step(context.Background(), []byte("\x00alice\x00open-sesame")); !rejected(err, "the exchange is over") {
		t.Errorf("a second token to PLAIN: %v", err)
	}
}

// scramClient is the other side of a SCRAM exchange, written from the
// specification: what a client does, to try the broker's side with.
type scramClient struct {
	mechanism, name, password string
	// nonce is the client's, and binding the encoding of the header its
	// first message starts with.
	nonce, binding string
	// bare is the first message without the header.
	bare                 string
	serverKey, storedKey []byte
	exchanged            string
}

func newScramClient(t *testing.T, mechanism, name, password string) *scramClient {
	t.Helper()
	return &scramClient{mechanism: mechanism, name: name, password: password, nonce: "client-nonce-123456", binding: "biws"}
}

// first is the client's first message: the header for no channel binding,
// the name with its commas and equals signs escaped, and a nonce.
func (c *scramClient) first(header string) []byte {
	name := strings.NewReplacer("=", "=3D", ",", "=2C").Replace(c.name)
	c.bare = "n=" + name + ",r=" + c.nonce
	c.binding = base64.StdEncoding.EncodeToString([]byte(header))
	return []byte(header + c.bare)
}

// last takes the broker's first message and returns the client's last, with
// its proof over the exchange so far.
func (c *scramClient) last(t *testing.T, brokerFirst string) []byte {
	t.Helper()
	attrs, err := attributesOf(brokerFirst)
	if err != nil {
		t.Fatalf("the broker's first message %q: %v", brokerFirst, err)
	}
	salt, err := base64.StdEncoding.DecodeString(attrs["s"])
	if err != nil {
		t.Fatalf("the salt %q: %v", attrs["s"], err)
	}
	iterations, _ := strconv.Atoi(attrs["i"])
	newHash, _ := hashOf(c.mechanism)
	salted := pbkdf2.Key([]byte(c.password), salt, iterations, newHash().Size(), newHash)
	clientKey := mac(newHash, salted, []byte(clientKeyLabel))
	c.storedKey, c.serverKey = digest(newHash, clientKey), mac(newHash, salted, []byte(serverKeyLabel))
	withoutProof := "c=" + c.binding + ",r=" + attrs["r"]
	c.exchanged = c.bare + "," + brokerFirst + "," + withoutProof
	signature := mac(newHash, c.storedKey, []byte(c.exchanged))
	proof := make([]byte, len(clientKey))
	for i := range proof {
		proof[i] = clientKey[i] ^ signature[i]
	}
	return []byte(withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof))
}

// signed says whether the broker's last message carries the signature the
// client expects of a broker that holds a key of its password.
func (c *scramClient) signed(t *testing.T, brokerLast string) bool {
	t.Helper()
	newHash, _ := hashOf(c.mechanism)
	want := "v=" + base64.StdEncoding.EncodeToString(mac(newHash, c.serverKey, []byte(c.exchanged)))
	if brokerLast != want {
		t.Errorf("the broker's last message is %q, want %q", brokerLast, want)
		return false
	}
	return true
}

// The exchange as SCRAM has it, with either hash and either header.
func TestSCRAM(t *testing.T) {
	for _, mechanism := range []string{ScramSHA256, ScramSHA512} {
		for _, tc := range []struct {
			name, header string
		}{
			{"no channel binding", "n,,"},
			{"a client that could bind but does not", "y,,"},
		} {
			t.Run(mechanism+" "+tc.name, func(t *testing.T) {
				a, creds := newAuthenticator(t)
				give(t, creds, mechanism, "alice", "open-sesame")
				x, err := a.Begin(mechanism)
				if err != nil {
					t.Fatalf("Begin: %v", err)
				}
				c := newScramClient(t, mechanism, "alice", "open-sesame")
				reply, done, err := x.Step(context.Background(), c.first(tc.header))
				if err != nil || done {
					t.Fatalf("the first message: reply %q, done %t, err %v", reply, done, err)
				}
				reply, done, err = x.Step(context.Background(), c.last(t, string(reply)))
				if err != nil || !done || x.Principal() != "alice" || !c.signed(t, string(reply)) {
					t.Fatalf("the last message: reply %q, done %t, principal %q, err %v", reply, done, x.Principal(), err)
				}
				// Over once and for all.
				if _, _, err := x.Step(context.Background(), c.last(t, "r=x")); !rejected(err, "the exchange is over") {
					t.Errorf("a third message: %v", err)
				}
			})
		}
	}
}

// A name with a comma or an equals sign in it is escaped on the wire, and
// is the user's own on either side of it.
func TestSCRAMNameIsEscaped(t *testing.T) {
	a, creds := newAuthenticator(t)
	give(t, creds, ScramSHA256, "a=b,c", "open-sesame")
	x, _ := a.Begin(ScramSHA256)
	c := newScramClient(t, ScramSHA256, "a=b,c", "open-sesame")
	first := c.first("n,,")
	if !strings.HasPrefix(string(first), "n,,n=a=3Db=2Cc,r=") {
		t.Fatalf("the first message is %q", first)
	}
	reply, done, err := x.Step(context.Background(), first)
	if err != nil || done {
		t.Fatalf("the first message: %v", err)
	}
	if reply, done, err = x.Step(context.Background(), c.last(t, string(reply))); err != nil || !done || x.Principal() != "a=b,c" || !c.signed(t, string(reply)) {
		t.Errorf("the last message: reply %q, principal %q, err %v", reply, x.Principal(), err)
	}
}

func TestSCRAMRefuses(t *testing.T) {
	for _, mechanism := range []string{ScramSHA256, ScramSHA512} {
		t.Run(mechanism, func(t *testing.T) {
			ctx := context.Background()
			a, creds := newAuthenticator(t)
			give(t, creds, mechanism, "alice", "open-sesame")
			begin := func() Exchange {
				x, err := a.Begin(mechanism)
				if err != nil {
					t.Fatalf("Begin: %v", err)
				}
				return x
			}
			// To the last step: the client's first message is taken,
			// and the broker's first kept for the client's last.
			toLast := func(c *scramClient) (Exchange, string) {
				x := begin()
				reply, done, err := x.Step(ctx, c.first("n,,"))
				if err != nil || done {
					t.Fatalf("the first message: %v", err)
				}
				return x, string(reply)
			}

			// A wrong password is refused at the last step, with no
			// signature, and so is a user there is not: its first
			// message is answered as any other's, with a salt and an
			// iteration count, and nothing tells it apart before the end.
			for name, c := range map[string]*scramClient{
				"a wrong password":    newScramClient(t, mechanism, "alice", "wrong"),
				"a user there is not": newScramClient(t, mechanism, "nobody", "open-sesame"),
			} {
				x, brokerFirst := toLast(c)
				if _, err := attributesOf(brokerFirst); err != nil {
					t.Errorf("%s: the first message is answered with %q, which is not SCRAM's: %v", name, brokerFirst, err)
				}
				reply, done, err := x.Step(ctx, c.last(t, brokerFirst))
				if !rejected(err, "Invalid username or password") || !done || reply != nil || x.Principal() != "" {
					t.Errorf("%s: reply %q, done %t, principal %q, err %v; want the client refused", name, reply, done, x.Principal(), err)
				}
			}

			// What is not written as SCRAM has it is refused where it
			// comes, and said so.
			firsts := map[string]struct{ message, reason string }{
				"channel binding":            {"p=tls-unique,n=alice,r=abc", "channel binding is not supported"},
				"no header":                  {"n=alice,r=abc", "the first message does not start as SCRAM has it"},
				"no user":                    {"n,,r=abc", "the first message names no user or carries no nonce"},
				"no nonce":                   {"n,,n=alice", "the first message names no user or carries no nonce"},
				"an empty nonce":             {"n,,n=alice,r=", `"r=" is not an attribute`},
				"a mandatory extension":      {"n,,m=plus,n=alice,r=abc", "a mandatory extension is not supported"},
				"an attribute with no value": {"n,,n=alice,r", `"r" is not an attribute`},
				"the user given twice":       {"n,,n=alice,n=bob,r=abc", `the attribute "n" is given twice`},
				"a half escape":              {"n,,n=ali=,r=abc", "the user's name ends in a half escape"},
				"no such escape":             {"n,,n=ali=4Xce,r=abc", "the user's name has an escape that is not one"},
			}
			for name, tc := range firsts {
				reply, done, err := begin().Step(ctx, []byte(tc.message))
				if !rejected(err, tc.reason) || !done || reply != nil {
					t.Errorf("%s: reply %q, done %t, err %v; want the client refused with %q", name, reply, done, err, tc.reason)
				}
			}
			lasts := map[string]struct {
				mutate func(last string) string
				reason string
			}{
				"no proof": {
					func(last string) string { before, _, _ := strings.Cut(last, ",p="); return before },
					"the last message carries no proof",
				},
				"the nonce given back wrong": {
					func(last string) string { return strings.Replace(last, ",r=", ",r=x", 1) },
					"the nonce given back is not the one the exchange was given",
				},
				"another binding than the first message had": {
					func(last string) string { return strings.Replace(last, "c=biws", "c=eSws", 1) },
					"the channel binding given back is not the one the exchange started with",
				},
				"an authorization identity": {
					func(last string) string { return strings.Replace(last, ",p=", ",a=alice,p=", 1) },
					"an authorization identity is not supported",
				},
				"a proof that is not base64": {
					func(last string) string { before, _, _ := strings.Cut(last, ",p="); return before + ",p=!!!" },
					"the proof is not base64",
				},
				"a proof with a bit flipped": {
					func(last string) string {
						before, proof, _ := strings.Cut(last, ",p=")
						raw, _ := base64.StdEncoding.DecodeString(proof)
						raw[0] ^= 1
						return before + ",p=" + base64.StdEncoding.EncodeToString(raw)
					},
					"Invalid username or password",
				},
				"a proof that is too short": {
					func(last string) string { before, _, _ := strings.Cut(last, ",p="); return before + ",p=AAAA" },
					"Invalid username or password",
				},
			}
			for name, tc := range lasts {
				c := newScramClient(t, mechanism, "alice", "open-sesame")
				x, brokerFirst := toLast(c)
				reply, done, err := x.Step(ctx, []byte(tc.mutate(string(c.last(t, brokerFirst)))))
				if !rejected(err, tc.reason) || !done || reply != nil || x.Principal() != "" {
					t.Errorf("%s: reply %q, done %t, principal %q, err %v; want the client refused with %q", name, reply, done, x.Principal(), err, tc.reason)
				}
			}
		})
	}
}

func TestNew(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Error("New made an authenticator with nothing to check clients against")
	}
	creds := mem.New()
	if _, err := New(Config{Credentials: creds, Mechanisms: []string{Plain, "GSSAPI"}}); err == nil {
		t.Error("New made an authenticator of a mechanism the broker does not speak")
	}
	if _, err := New(Config{Credentials: creds, Mechanisms: []string{}}); err != nil {
		t.Errorf("New with no mechanism named: %v", err)
	}
	a, err := New(Config{Credentials: creds, Mechanisms: []string{ScramSHA512, Plain}})
	if err != nil {
		t.Fatal(err)
	}
	if !a.Enabled() || strings.Join(a.Mechanisms(), " ") != "PLAIN SCRAM-SHA-512" {
		t.Errorf("the authenticator is enabled %t and offers %q", a.Enabled(), a.Mechanisms())
	}
	if _, err := a.Begin(ScramSHA256); !errors.Is(err, ErrUnsupportedMechanism) {
		t.Errorf("a mechanism not offered: %v", err)
	}
	if _, err := a.Begin("GSSAPI"); !errors.Is(err, ErrUnsupportedMechanism) {
		t.Errorf("a mechanism there is no such thing as: %v", err)
	}
	// Every mechanism offered starts an exchange.
	all, _ := New(Config{Credentials: creds})
	for _, m := range Mechanisms {
		x, err := all.Begin(m)
		if err != nil || x == nil || x.Principal() != "" {
			t.Errorf("%s: Begin gave %v, %v", m, x, err)
		}
	}
}

// A failure is made to wait before it is answered, by the config's delay.
func TestFailureIsDelayed(t *testing.T) {
	creds := mem.New()
	a, err := New(Config{Credentials: creds, FailureDelay: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range Mechanisms {
		x, _ := a.Begin(m)
		started := time.Now()
		_, done, err := x.Step(context.Background(), []byte("nobody\x00whatever"))
		if waited := time.Since(started); !done || err == nil || waited < 20*time.Millisecond {
			t.Errorf("%s: done %t, err %v after %s; want a failure after the delay", m, done, err, waited)
		}
	}
}

// A credential that is not one is the broker's doing, and is not laid at the
// client's door.
func TestUnreadableCredential(t *testing.T) {
	creds := mem.New()
	for _, m := range Mechanisms {
		if err := creds.UpsertPrincipal(context.Background(), store.PrincipalCredential{Name: "alice", Mechanism: m, Credential: []byte("not a credential")}); err != nil {
			t.Fatal(err)
		}
	}
	a, _ := New(Config{Credentials: creds})
	var clientError *AuthenticationError
	for _, m := range Mechanisms {
		token := []byte("n,,n=alice,r=abc")
		if m == Plain {
			token = []byte(string([]byte{0}) + "alice" + string([]byte{0}) + "whatever")
		}
		x, _ := a.Begin(m)
		_, _, err := x.Step(context.Background(), token)
		if err == nil || errors.As(err, &clientError) || !strings.Contains(err.Error(), "alice") {
			t.Errorf("%s: %v, want an error of the broker's own naming the user", m, err)
		}
	}
}
