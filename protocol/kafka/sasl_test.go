package kafka_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// testAuth is an authenticator of one mechanism, TEST: it asks a client for
// its password, and takes it as the user it named if the password opens.
type testAuth struct{}

func (testAuth) Enabled() bool { return true }

func (testAuth) Mechanisms() []string { return []string{"TEST"} }

func (testAuth) Begin(mechanism string) (auth.Exchange, error) {
	if mechanism != "TEST" {
		return nil, auth.ErrUnsupportedMechanism
	}
	return &testExchange{}, nil
}

// testExchange is the exchange: a token naming the user, answered with a
// demand for the password, and then the password.
type testExchange struct {
	user string
}

func (e *testExchange) Step(_ context.Context, token []byte) ([]byte, bool, error) {
	if e.user == "" {
		e.user = string(token)
		return []byte("password?"), false, nil
	}
	if string(token) != "open-sesame" {
		return nil, true, &auth.AuthenticationError{Reason: "wrong password"}
	}
	return []byte("welcome"), true, nil
}

func (e *testExchange) Principal() string {
	return e.user
}

// handshake asks the broker for the mechanism at the version.
func handshake(ctx context.Context, t *testing.T, c *kafkaclient.Client, version int16, mechanism string) *kmsg.SASLHandshakeResponse {
	t.Helper()
	return ask[*kmsg.SASLHandshakeResponse](ctx, t, c, &kmsg.SASLHandshakeRequest{Version: version, Mechanism: mechanism})
}

// token carries one token of the exchange in a SASLAuthenticate request.
func token(ctx context.Context, t *testing.T, c *kafkaclient.Client, token []byte) *kmsg.SASLAuthenticateResponse {
	t.Helper()
	return ask[*kmsg.SASLAuthenticateResponse](ctx, t, c, &kmsg.SASLAuthenticateRequest{Version: 2, SASLAuthBytes: token})
}

// A listener that authenticates lets a connection ask about the protocol and
// authenticate, and nothing else until it has.
func TestSASL(t *testing.T) {
	b := startBroker(t, testAuth{}, nil)
	ctx := context.Background()

	// The protocol is asked about by anyone.
	c := dial(t, b)
	if resp := ask[*kmsg.ApiVersionsResponse](ctx, t, c, &kmsg.ApiVersionsRequest{Version: 3}); resp.ErrorCode != 0 {
		t.Errorf("ApiVersions before authenticating: error %d", resp.ErrorCode)
	}
	// Anything else ends the connection.
	if _, err := c.Request(ctx, &kmsg.MetadataRequest{}); err == nil {
		t.Error("a request went through before the connection authenticated")
	}

	// A token with no exchange in progress is refused, and the connection
	// stays for what may come.
	c = dial(t, b)
	if resp := token(ctx, t, c, []byte("alice")); resp.ErrorCode != 34 {
		t.Errorf("a token with no exchange: error %d, want 34", resp.ErrorCode)
	}

	// A mechanism the broker does not speak is refused with the ones it
	// does, and the connection is closed once that is said.
	c = dial(t, b)
	if resp := handshake(ctx, t, c, 1, "PLAIN"); resp.ErrorCode != 33 || !slices.Equal(resp.SupportedMechanisms, []string{"TEST"}) {
		t.Errorf("a mechanism the broker does not speak: %+v", resp)
	}
	if _, err := c.Request(ctx, &kmsg.ApiVersionsRequest{}); err == nil {
		t.Error("the connection stayed open after a mechanism the broker does not speak")
	}

	// The mechanism it speaks, and then the exchange, a token at a time in
	// a SASLAuthenticate request, until it is over.
	c = dial(t, b)
	if resp := handshake(ctx, t, c, 1, "TEST"); resp.ErrorCode != 0 {
		t.Errorf("the handshake: %+v", resp)
	}
	if step := token(ctx, t, c, []byte("alice")); step.ErrorCode != 0 || string(step.SASLAuthBytes) != "password?" {
		t.Errorf("the first token: %+v", step)
	}
	if step := token(ctx, t, c, []byte("open-sesame")); step.ErrorCode != 0 || string(step.SASLAuthBytes) != "welcome" {
		t.Errorf("the password: %+v", step)
	}
	// Over, everything is answered.
	if resp := metadataOf(ctx, t, c, 1, "anything"); resp.ErrorCode != 0 || len(resp.Brokers) != 1 {
		t.Errorf("after authenticating: %+v", resp)
	}

	// Half way through is not authenticated, and anything else ends the
	// connection there.
	c = dial(t, b)
	handshake(ctx, t, c, 1, "TEST")
	token(ctx, t, c, []byte("alice"))
	if _, err := c.Request(ctx, &kmsg.MetadataRequest{}); err == nil {
		t.Error("a request went through half way through authenticating")
	}

	// A client may authenticate again. What goes wrong is said to it, with
	// the reason, and it stays as it was: authenticated as before.
	c = dial(t, b)
	handshake(ctx, t, c, 1, "TEST")
	token(ctx, t, c, []byte("alice"))
	token(ctx, t, c, []byte("open-sesame"))
	if resp := handshake(ctx, t, c, 1, "TEST"); resp.ErrorCode != 0 {
		t.Errorf("a second handshake: %+v", resp)
	}
	token(ctx, t, c, []byte("bob"))
	if bad := token(ctx, t, c, []byte("nope")); bad.ErrorCode != 58 || bad.ErrorMessage == nil || !strings.Contains(*bad.ErrorMessage, "wrong password") {
		t.Errorf("a wrong password: %+v", bad)
	}
	if resp := metadataOf(ctx, t, c, 1, "anything"); resp.ErrorCode != 0 {
		t.Errorf("after a failed authentication: error %d", resp.ErrorCode)
	}

	// Version 0 of the handshake carries the exchange in bare packets,
	// which is all the connection speaks until the exchange is over.
	c = dial(t, b)
	if resp := handshake(ctx, t, c, 0, "TEST"); resp.ErrorCode != 0 {
		t.Errorf("the handshake in version 0: %+v", resp)
	}
	for _, step := range []struct{ token, want string }{{"carol", "password?"}, {"open-sesame", "welcome"}} {
		reply, err := c.Token(ctx, []byte(step.token))
		if err != nil || string(reply) != step.want {
			t.Errorf("the token %q: %q, %v; want %q", step.token, reply, err, step.want)
		}
	}
	// Over, the connection speaks requests again.
	if resp := metadataOf(ctx, t, c, 1, "anything"); resp.ErrorCode != 0 {
		t.Errorf("after the bare exchange: error %d", resp.ErrorCode)
	}
	// The bare exchange has no way to say what went wrong: the connection
	// is closed instead.
	c = dial(t, b)
	handshake(ctx, t, c, 0, "TEST")
	if _, err := c.Token(ctx, []byte("dave")); err != nil {
		t.Fatalf("the token naming the user: %v", err)
	}
	if _, err := c.Token(ctx, []byte("wrong")); err == nil {
		t.Error("the connection stayed open after a wrong password")
	}
}

// Without an authenticator there is nothing to authenticate against: the
// SASL requests say so, and everything else is answered to anyone.
func TestSASLDisabled(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	if resp := handshake(ctx, t, c, 1, "PLAIN"); resp.ErrorCode != 34 || len(resp.SupportedMechanisms) != 0 {
		t.Errorf("the handshake: %+v", resp)
	}
	if resp := token(ctx, t, c, []byte("alice")); resp.ErrorCode != 34 {
		t.Errorf("a token: error %d, want 34", resp.ErrorCode)
	}
	if resp := metadataOf(ctx, t, c, 1, "anything"); resp.ErrorCode != 0 {
		t.Errorf("a request: error %d", resp.ErrorCode)
	}
}

// The broker keeps no ACLs, and answers as Kafka does with its authorizer
// switched off.
func TestACLsAreDisabled(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	if resp := ask[*kmsg.DescribeACLsResponse](ctx, t, c, &kmsg.DescribeACLsRequest{Version: 3}); resp.ErrorCode != 54 || len(resp.Resources) != 0 {
		t.Errorf("DescribeACLs: %+v", resp)
	}
	created := ask[*kmsg.CreateACLsResponse](ctx, t, c, &kmsg.CreateACLsRequest{Version: 3, Creations: []kmsg.CreateACLsRequestCreation{{}, {}}})
	if len(created.Results) != 2 || created.Results[0].ErrorCode != 54 || created.Results[1].ErrorCode != 54 {
		t.Errorf("CreateACLs: %+v", created.Results)
	}
	deleted := ask[*kmsg.DeleteACLsResponse](ctx, t, c, &kmsg.DeleteACLsRequest{Version: 3, Filters: []kmsg.DeleteACLsRequestFilter{{}, {}}})
	if len(deleted.Results) != 2 || deleted.Results[0].ErrorCode != 54 || deleted.Results[1].ErrorCode != 54 {
		t.Errorf("DeleteACLs: %+v", deleted.Results)
	}
}

// Nothing is ever reassigned: the cluster has the one broker.
func TestListPartitionReassignments(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 2)
	resp := ask[*kmsg.ListPartitionReassignmentsResponse](ctx, t, c, &kmsg.ListPartitionReassignmentsRequest{Topics: []kmsg.ListPartitionReassignmentsRequestTopic{{Topic: "orders"}, {Topic: "missing"}}})
	if resp.ErrorCode != 0 || len(resp.Topics) != 2 || resp.Topics[0].Topic != "orders" || len(resp.Topics[0].Partitions) != 0 || resp.Topics[1].Topic != "missing" {
		t.Errorf("ListPartitionReassignments: %+v", resp)
	}
}
