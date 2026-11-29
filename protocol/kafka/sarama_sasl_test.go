package kafka_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/xdg-go/scram"
)

// selfSigned is a TLS certificate for the loopback address, which a test
// broker serves and a test client takes without checking: both are the
// test's own.
func selfSigned(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "riverstream-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// saramaSCRAM gives sarama's config the SCRAM client it speaks a mechanism
// with. Sarama has none of its own: this is the xdg-go/scram one, written
// from the RFCs as this broker's side was, by others.
func saramaSCRAM(t *testing.T, cfg *sarama.Config, mechanism sarama.SASLMechanism) {
	t.Helper()
	var hash scram.HashGeneratorFcn
	switch mechanism {
	case sarama.SASLTypeSCRAMSHA256:
		hash = scram.SHA256
	case sarama.SASLTypeSCRAMSHA512:
		hash = scram.SHA512
	default:
		return
	}
	cfg.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
		// A conversation is the exchange itself, one to a connection.
		return &scramClient{hash: hash}
	}
}

// scramClient is the xdg-go conversation as sarama wants one: sarama names
// the user and the password when it begins, and asks for the first message
// with no challenge.
type scramClient struct {
	hash scram.HashGeneratorFcn
	conv *scram.ClientConversation
}

func (c *scramClient) Begin(user, password, authzID string) error {
	client, err := c.hash.NewClient(user, password, authzID)
	if err != nil {
		return err
	}
	c.conv = client.NewConversation()
	return nil
}

func (c *scramClient) Step(challenge string) (string, error) { return c.conv.Step(challenge) }

func (c *scramClient) Done() bool { return c.conv.Done() }

// saramaTLS is sarama's config over TLS to a broker whose certificate is
// the test's own, and so not checked.
func saramaTLS(cfg *sarama.Config) {
	cfg.Net.TLS.Enable = true
	cfg.Net.TLS.Config = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // a test broker's own certificate
}

// Sarama authenticates with every mechanism the broker speaks, over TLS as
// over a plain connection, and is kept out with a wrong password.
func TestSaramaSASL(t *testing.T) {
	cases := []struct {
		name       string
		mechanism  sarama.SASLMechanism
		credential string
		tls        bool
	}{
		{"PLAIN", sarama.SASLTypePlaintext, auth.Plain, false},
		{"SCRAM-SHA-256", sarama.SASLTypeSCRAMSHA256, auth.ScramSHA256, false},
		{"SCRAM-SHA-512 over TLS", sarama.SASLTypeSCRAMSHA512, auth.ScramSHA512, true},
		{"PLAIN over TLS", sarama.SASLTypePlaintext, auth.Plain, true},
	}
	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			backend := mem.New()
			cred, err := auth.NewCredential(c.credential, "open-sesame", 0)
			if err != nil {
				t.Fatal(err)
			}
			raw, _ := cred.AppendBinary(nil)
			if err := backend.UpsertPrincipal(ctx, store.PrincipalCredential{Name: "alice", Mechanism: c.credential, Credential: raw}); err != nil {
				t.Fatal(err)
			}
			authenticator, err := auth.New(auth.Config{Credentials: backend})
			if err != nil {
				t.Fatal(err)
			}
			var serverTLS *tls.Config
			if c.tls {
				certificate := selfSigned(t)
				serverTLS = &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}
			}
			b := startServer(t, kafka.Config{ClusterID: "test-cluster", Auth: authenticator, Logger: quiet()}, backend, serverTLS, nil)

			cfg := saramaConfig(t, sarama.DefaultVersion)
			cfg.Net.SASL.Enable = true
			cfg.Net.SASL.Mechanism = c.mechanism
			cfg.Net.SASL.User, cfg.Net.SASL.Password = "alice", "open-sesame"
			saramaSCRAM(t, cfg, c.mechanism)
			if c.tls {
				saramaTLS(cfg)
			}
			admin, err := sarama.NewClusterAdmin([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewClusterAdmin: %v", err)
			}
			defer admin.Close()
			topic := fmt.Sprintf("sasl-%d", i)
			if err := admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false); err != nil {
				t.Fatalf("CreateTopic: %v", err)
			}
			producer, err := sarama.NewSyncProducer([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewSyncProducer: %v", err)
			}
			defer producer.Close()
			var sent []string
			for i := range 3 {
				value := topic + "-" + string(rune('a'+i))
				if _, _, err := producer.SendMessage(&sarama.ProducerMessage{Topic: topic, Value: sarama.StringEncoder(value)}); err != nil {
					t.Fatalf("SendMessage: %v", err)
				}
				sent = append(sent, value)
			}
			consumer, err := sarama.NewConsumer([]string{b.addr}, cfg)
			if err != nil {
				t.Fatalf("NewConsumer: %v", err)
			}
			defer consumer.Close()
			pc, err := consumer.ConsumePartition(topic, 0, sarama.OffsetOldest)
			if err != nil {
				t.Fatalf("ConsumePartition: %v", err)
			}
			if got := readMessages(t, pc, 3); !slices.Equal(got, sent) {
				t.Errorf("the consumer read %q, want %q", got, sent)
			}
			if err := pc.Close(); err != nil {
				t.Errorf("closing the partition: %v", err)
			}

			// A wrong password, or none given, keeps a client out.
			for name, password := range map[string]string{"a wrong password": "let-me-in", "no password": ""} {
				bad := saramaConfig(t, sarama.DefaultVersion)
				bad.Net.SASL.Enable = true
				bad.Net.SASL.Mechanism = c.mechanism
				bad.Net.SASL.User, bad.Net.SASL.Password = "alice", password
				saramaSCRAM(t, bad, c.mechanism)
				if c.tls {
					saramaTLS(bad)
				}
				if producer, err := sarama.NewSyncProducer([]string{b.addr}, bad); err == nil {
					producer.Close()
					t.Errorf("%s was let in", name)
				}
			}
			// And a client that does not authenticate at all.
			plain := saramaConfig(t, sarama.DefaultVersion)
			if c.tls {
				saramaTLS(plain)
			}
			if admin, err := sarama.NewClusterAdmin([]string{b.addr}, plain); err == nil {
				admin.Close()
				t.Error("a client with no credentials was let in")
			}
		})
	}
}

// A SCRAM credential made over the wire, as a Kafka admin client makes it,
// lets its user in.
func TestSaramaSCRAMCredentialMadeOverTheWire(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	salt := []byte("a salt from the client")
	password := []byte("made-over-the-wire")
	salted := scramSalted(string(password), salt, 4096, 32)
	resp := ask[*kmsg.AlterUserSCRAMCredentialsResponse](ctx, t, c, &kmsg.AlterUserSCRAMCredentialsRequest{
		Upsertions: []kmsg.AlterUserSCRAMCredentialsRequestUpsertion{{Name: "bob", Mechanism: 1, Iterations: 4096, Salt: salt, SaltedPassword: salted}},
	})
	if len(resp.Results) != 1 || resp.Results[0].ErrorCode != 0 {
		t.Fatalf("AlterUserSCRAMCredentials: %+v", resp.Results)
	}

	// A broker that insists on authentication over the same credentials.
	creds, ok := store.AsPrincipalStore(b.store)
	if !ok {
		t.Fatal("the test backend keeps no credentials")
	}
	authenticator, err := auth.New(auth.Config{Credentials: creds})
	if err != nil {
		t.Fatal(err)
	}
	secured := startServer(t, kafka.Config{ClusterID: "test-cluster", Auth: authenticator, Logger: quiet()}, b.store, nil, nil)
	cfg := saramaConfig(t, sarama.DefaultVersion)
	cfg.Net.SASL.Enable = true
	cfg.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
	cfg.Net.SASL.User, cfg.Net.SASL.Password = "bob", string(password)
	saramaSCRAM(t, cfg, cfg.Net.SASL.Mechanism)
	admin, err := sarama.NewClusterAdmin([]string{secured.addr}, cfg)
	if err != nil {
		t.Fatalf("NewClusterAdmin with the credential made over the wire: %v", err)
	}
	admin.Close()
}

// A broker serves TLS to a client that checks its certificate against the
// one it was given, and refuses one that checks it against another.
func TestTLSIsCheckedByTheClient(t *testing.T) {
	certificate := selfSigned(t)
	certPEM := pemOf(t, certificate.Certificate[0])
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(certPEM) {
		t.Fatal("the certificate does not read as PEM")
	}
	other := selfSigned(t)
	otherPool := x509.NewCertPool()
	if !otherPool.AppendCertsFromPEM(pemOf(t, other.Certificate[0])) {
		t.Fatal("the other certificate does not read as PEM")
	}
	b := startServer(t, kafka.Config{ClusterID: "test-cluster", Logger: quiet()}, mem.New(), &tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12}, nil)

	for name, tc := range map[string]struct {
		pool  *x509.CertPool
		letIn bool
	}{
		"the broker's own certificate": {pool, true},
		"another certificate":          {otherPool, false},
	} {
		cfg := saramaConfig(t, sarama.DefaultVersion)
		cfg.Net.TLS.Enable = true
		cfg.Net.TLS.Config = &tls.Config{RootCAs: tc.pool, MinVersion: tls.VersionTLS12}
		admin, err := sarama.NewClusterAdmin([]string{b.addr}, cfg)
		switch {
		case err != nil && tc.letIn:
			t.Errorf("%s: the client was kept out: %v", name, err)
		case err == nil && !tc.letIn:
			admin.Close()
			t.Errorf("%s: the client was let in", name)
		case err == nil:
			admin.Close()
		}
	}
}

// pemOf is a DER certificate as PEM.
func pemOf(t *testing.T, der []byte) []byte {
	t.Helper()
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
