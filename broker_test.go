package riverstream_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream"
	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// quiet is the logger the test brokers say nothing to.
func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newBroker is a broker over the memory backend, with its listener and its
// operations endpoint on free ports, configured as the test wants. It is
// closed with the test.
func newBroker(t *testing.T, configure func(*riverstream.Config)) *riverstream.Broker {
	t.Helper()
	cfg := riverstream.DefaultConfig()
	cfg.Listeners[0].Addr, cfg.Admin.Addr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.Logger = quiet()
	if configure != nil {
		configure(&cfg)
	}
	b, err := riverstream.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// ask sends a request and returns the answer, read as the response P.
func ask[P kmsg.Response](ctx context.Context, t *testing.T, c *kafkaclient.Client, req kmsg.Request) P {
	t.Helper()
	resp, err := c.Request(ctx, req)
	if err != nil {
		t.Fatalf("%s version %d: %v", kmsg.NameForKey(req.Key()), req.GetVersion(), err)
	}
	out, ok := resp.(P)
	if !ok {
		t.Fatalf("%s version %d: the answer came as %T", kmsg.NameForKey(req.Key()), req.GetVersion(), req)
	}
	return out
}

// served runs the broker until the test ends, and waits until it answers:
// over TLS where the listener is served so.
func served(t *testing.T, b *riverstream.Broker, tlsCfg *tls.Config) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run returned %v once its context ended", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("Run did not return once its context ended")
		}
	})
	waitServing(t, b, tlsCfg)
}

// dial connects a client to the broker, closed with the test.
func dial(t *testing.T, addr string, tlsCfg *tls.Config) *kafkaclient.Client {
	t.Helper()
	c, err := kafkaclient.DialTLS(context.Background(), addr, tlsCfg)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// oneRecord is a record batch of one record.
func oneRecord(value string) []byte {
	batch, err := record.NewBuilder().Add(0, 0, nil, []byte(value), nil).Build(0, time.Now().UnixMilli())
	if err != nil {
		panic(err)
	}
	return batch.Bytes()
}

// valuesIn are the values of every record of the batches in a fetch answer.
func valuesIn(t *testing.T, data []byte) []string {
	t.Helper()
	var out []string
	for len(data) > 0 {
		batch, rest, err := record.ParseFirst(data)
		if err != nil {
			t.Fatalf("a fetched batch does not parse: %v", err)
		}
		records, err := batch.Records()
		if err != nil {
			t.Fatalf("records: %v", err)
		}
		for _, r := range records {
			out = append(out, string(r.Value))
		}
		data = rest
	}
	return out
}

// A broker made in process is reached by a Kafka client at the address it
// hands out before it is served, and by an operations endpoint.
func TestBrokerServesInProcess(t *testing.T) {
	b := newBroker(t, nil)
	kafkaAddr, adminAddr := b.KafkaAddr(), b.AdminAddr()
	if kafkaAddr == "" || adminAddr == "" || kafkaAddr == adminAddr {
		t.Fatalf("the broker is at %q and its endpoint at %q", kafkaAddr, adminAddr)
	}
	if b.ClusterID() == "" {
		t.Error("the broker presents as no cluster")
	}
	served(t, b, nil)

	c := dial(t, kafkaAddr, nil)
	ctx := context.Background()
	meta := ask[*kmsg.MetadataResponse](ctx, t, c, &kmsg.MetadataRequest{Version: 12})
	if len(meta.Brokers) != 1 || meta.Brokers[0].Host != "127.0.0.1" || fmt.Sprint(meta.Brokers[0].Port) != strings.Split(kafkaAddr, ":")[1] {
		t.Errorf("the metadata tells of the brokers %+v for a broker at %s", meta.Brokers, kafkaAddr)
	}
	if meta.ClusterID == nil || *meta.ClusterID != b.ClusterID() {
		t.Errorf("the metadata names cluster %v, where the broker presents as %q", meta.ClusterID, b.ClusterID())
	}
	// A record goes round.
	created := ask[*kmsg.CreateTopicsResponse](ctx, t, c, &kmsg.CreateTopicsRequest{Topics: []kmsg.CreateTopicsRequestTopic{{Topic: "orders", NumPartitions: 2, ReplicationFactor: 1}}})
	if created.Topics[0].ErrorCode != 0 {
		t.Fatalf("CreateTopics: error %d", created.Topics[0].ErrorCode)
	}
	produced := ask[*kmsg.ProduceResponse](ctx, t, c, &kmsg.ProduceRequest{Version: 12, Acks: -1, Topics: []kmsg.ProduceRequestTopic{{Topic: "orders", Partitions: []kmsg.ProduceRequestTopicPartition{{Partition: 0, Records: oneRecord("v")}}}}})
	if p := produced.Topics[0].Partitions[0]; p.ErrorCode != 0 || p.BaseOffset != 0 {
		t.Errorf("Produce: %+v", p)
	}
	fetched := ask[*kmsg.FetchResponse](ctx, t, c, &kmsg.FetchRequest{Version: 12, ReplicaID: -1, MaxWaitMillis: 0, MinBytes: 1, Topics: []kmsg.FetchRequestTopic{{Topic: "orders", Partitions: []kmsg.FetchRequestTopicPartition{{Partition: 0, FetchOffset: 0}}}}})
	if got := valuesIn(t, fetched.Topics[0].Partitions[0].RecordBatches); len(got) != 1 || got[0] != "v" {
		t.Errorf("Fetch: %q", got)
	}

	// The operations endpoint says the broker is well, what it has done,
	// and what it holds.
	resp, err := http.Get("http://" + adminAddr + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "ok" {
		t.Errorf("healthz: %d %q", resp.StatusCode, body)
	}
	resp, err = http.Get("http://" + adminAddr + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	var stats struct {
		Version    string `json:"version"`
		ClusterID  string `json:"cluster_id"`
		Streams    int    `json:"streams"`
		Partitions int32  `json:"partitions"`
		Listeners  []struct {
			Name, Protocol, Addr string
		} `json:"listeners"`
		Requests int64 `json:"requests_total"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatalf("stats: %v", err)
	}
	_ = resp.Body.Close()
	// The four requests of the client, and the one the readiness check made.
	if resp.StatusCode != http.StatusOK || stats.Version != riverstream.VersionString() || stats.ClusterID != b.ClusterID() || stats.Streams != 1 || stats.Partitions != 2 || stats.Requests != 5 || len(stats.Listeners) != 1 || stats.Listeners[0].Addr != kafkaAddr {
		t.Errorf("stats: %d %+v", resp.StatusCode, stats)
	}
	resp, err = http.Get("http://" + adminAddr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(body), `riverstream_requests_total{api="Produce"} 1`) || !strings.Contains(string(body), "riverstream_connections_total 2") {
		t.Errorf("metrics:\n%s", body)
	}
	// A page there is none of is not found.
	resp, _ = http.Get("http://" + adminAddr + "/nope")
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("an unknown page: %d", resp.StatusCode)
	}
}

// Run serves a broker once, returns when its context ends, and Close lets
// everything go, once.
func TestBrokerRunAndClose(t *testing.T) {
	b := newBroker(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	waitServing(t, b, nil)
	// Served once, a second Run is refused at once, and changes nothing.
	if err := b.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "once") {
		t.Errorf("a second Run: %v, want it refused", err)
	}
	select {
	case err := <-done:
		t.Fatalf("the first Run returned %v while the broker is served", err)
	default:
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run returned %v once its context ended", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return once its context ended")
	}
	addr := b.KafkaAddr()
	if err := b.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Errorf("Close again: %v", err)
	}
	// Nothing listens there any more.
	if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		c.Close()
		t.Error("the broker still listens after Close")
	}
	// A broker that was served is not served again, closed or not.
	if err := b.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "once") {
		t.Errorf("Run after Close: %v, want it refused", err)
	}
}

// A broker closed before it was ever run lets its listeners go, and is not
// served after.
func TestBrokerClosedBeforeRun(t *testing.T) {
	b := newBroker(t, nil)
	addr := b.KafkaAddr()
	if err := b.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		c.Close()
		t.Error("the broker still listens after Close")
	}
	if err := b.Run(context.Background()); err != nil {
		t.Errorf("Run after Close: %v, want nil", err)
	}
}

// Close while the broker is serving stops it, and Run returns.
func TestBrokerCloseWhileServing(t *testing.T) {
	b := newBroker(t, nil)
	// Until a client has been served, then stopped by Close alone.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	waitServing(t, b, nil)
	if err := b.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run returned %v when Close was called", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return once Close was called")
	}
}

// waitServing waits until the broker answers a client.
func waitServing(t *testing.T, b *riverstream.Broker, tlsCfg *tls.Config) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c, err := kafkaclient.DialTLS(context.Background(), b.KafkaAddr(), tlsCfg)
		if err == nil {
			short, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err = c.Request(short, &kmsg.ApiVersionsRequest{})
			cancel()
			_ = c.Close()
			if err == nil {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the broker at %s does not answer: %v", b.KafkaAddr(), err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// New refuses what it cannot serve, and leaves nothing half-made.
func TestNewRefusesWhatItCannotServe(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	cases := map[string]func(cfg *riverstream.Config){
		"an unknown storage": func(cfg *riverstream.Config) { cfg.Storage.URL = "redis://localhost" },
		"a negative node id": func(cfg *riverstream.Config) {
			id := int32(-1)
			cfg.NodeID = &id
		},
		"an unknown protocol":       func(cfg *riverstream.Config) { cfg.Listeners[0].Protocol = "amqp" },
		"no address":                func(cfg *riverstream.Config) { cfg.Listeners[0].Addr = "" },
		"an address there is not":   func(cfg *riverstream.Config) { cfg.Listeners[0].Addr = "300.300.300.300:9092" },
		"an address that is taken":  func(cfg *riverstream.Config) { cfg.Listeners[0].Addr = taken.Addr().String() },
		"two listeners of one name": func(cfg *riverstream.Config) { cfg.Listeners = append(cfg.Listeners, cfg.Listeners[0]) },
		"TLS without a certificate": func(cfg *riverstream.Config) { cfg.Listeners[0].TLS = &riverstream.TLSConfig{} },
		"an endpoint that is taken": func(cfg *riverstream.Config) { cfg.Admin.Addr = taken.Addr().String() },
		"credentials of the listener's own": func(cfg *riverstream.Config) {
			cfg.Listeners[0].Auth = &auth.Config{Credentials: mem.New()}
		},
		"an engine it cannot run":  func(cfg *riverstream.Config) { cfg.Engine.DefaultPartitions = -1 },
		"a protocol it cannot run": func(cfg *riverstream.Config) { cfg.Kafka.MaxFrameBytes = -1 },
	}
	for name, configure := range cases {
		cfg := riverstream.DefaultConfig()
		cfg.Listeners[0].Addr, cfg.Admin.Addr = "127.0.0.1:0", "127.0.0.1:0"
		configure(&cfg)
		if b, err := riverstream.New(cfg); err == nil {
			b.Close()
			t.Errorf("%s: New made a broker", name)
		}
	}
}

// A storage holds one cluster: the id is made at the first start, kept after,
// and a config naming another is refused.
func TestClusterIDIsKept(t *testing.T) {
	for _, backend := range []struct{ name, url string }{
		{"sqlite", "sqlite:" + filepath.Join(t.TempDir(), "riverstream.db")},
		{"pebble", "pebble:" + filepath.Join(t.TempDir(), "riverstream")},
	} {
		t.Run(backend.name, func(t *testing.T) { clusterIDIsKeptByAFile(t, backend.url) })
	}

	// A cluster id named for a storage with none is kept by it.
	fresh := riverstream.DefaultConfig()
	fresh.Storage.URL, fresh.ClusterID = "memory://", "named-cluster"
	fresh.Listeners[0].Addr, fresh.Logger = "127.0.0.1:0", quiet()
	b, err := riverstream.New(fresh)
	if err != nil || b.ClusterID() != "named-cluster" {
		t.Fatalf("a named cluster: %v, %q", err, b.ClusterID())
	}
	held, err := b.Store().MetaGet(context.Background(), store.MetaClusterID)
	if err != nil || held != "named-cluster" {
		t.Errorf("the storage keeps cluster %q, %v", held, err)
	}
	_ = b.Close()
	// Unknown schemes are refused by the default registry, and the known
	// ones are served by it.
	if _, err := riverstream.DefaultRegistry().Open(context.Background(), "ftp://x"); !stderrors.Is(err, errors.Unsupported) {
		t.Errorf("an unknown scheme: %v", err)
	}
}

// clusterIDIsKeptByAFile is TestClusterIDIsKept for a storage that keeps
// what it is given from one start to the next.
func clusterIDIsKeptByAFile(t *testing.T, storage string) {
	t.Helper()
	cfg := riverstream.DefaultConfig()
	cfg.Storage.URL, cfg.ClusterID = storage, ""
	cfg.Listeners[0].Addr = "127.0.0.1:0"
	cfg.Logger = quiet()
	b, err := riverstream.New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	id := b.ClusterID()
	if len(id) != 36 || b.Config().ClusterID != "" {
		t.Errorf("the broker made the cluster id %q", id)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// The next start over the storage presents as the same cluster.
	b, err = riverstream.New(cfg)
	if err != nil || b.ClusterID() != id {
		t.Fatalf("the second start: %v, cluster %q", err, b.ClusterID())
	}
	_ = b.Close()
	// A config naming the same cluster is fine, and one naming another is refused.
	same := cfg
	same.ClusterID = id
	if b, err := riverstream.New(same); err != nil {
		t.Errorf("naming the cluster the storage holds: %v", err)
	} else {
		_ = b.Close()
	}
	other := cfg
	other.ClusterID = "another-cluster"
	if b, err := riverstream.New(other); err == nil {
		b.Close()
		t.Error("a config naming another cluster than the storage holds was served")
	}
}

// A listener is served over TLS, to clients that trust its certificate.
func TestBrokerServesTLS(t *testing.T) {
	certFile, keyFile := writeCertificate(t, t.TempDir())
	pool := certificatePool(t, certFile)
	b := newBroker(t, func(cfg *riverstream.Config) {
		cfg.Listeners[0].TLS = &riverstream.TLSConfig{CertFile: certFile, KeyFile: keyFile}
	})
	clientTLS := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	served(t, b, clientTLS)

	// A client that trusts the broker's certificate is served.
	c := dial(t, b.KafkaAddr(), clientTLS)
	ctx := context.Background()
	if resp := ask[*kmsg.ApiVersionsResponse](ctx, t, c, &kmsg.ApiVersionsRequest{Version: 3}); resp.ErrorCode != 0 {
		t.Errorf("over TLS: error %d", resp.ErrorCode)
	}
	// One that trusts nothing of the broker's is not.
	if c, err := kafkaclient.DialTLS(ctx, b.KafkaAddr(), &tls.Config{MinVersion: tls.VersionTLS12}); err == nil {
		c.Close()
		t.Error("a client that trusts no certificate of the broker's was let in")
	}
	// Nor is a plain connection, which cannot handshake; the broker serves on.
	conn, err := net.Dial("tcp", b.KafkaAddr())
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte{0, 0, 0, 0}); err == nil {
		var one [1]byte
		if _, err := conn.Read(one[:]); err == nil {
			t.Error("a plain connection was answered over TLS")
		}
	}
	_ = conn.Close()
	c2 := dial(t, b.KafkaAddr(), clientTLS)
	ask[*kmsg.ApiVersionsResponse](ctx, t, c2, &kmsg.ApiVersionsRequest{Version: 3})
}

// A listener that authenticates lets in who has a credential, by every
// mechanism, and nobody else.
func TestBrokerAuthenticates(t *testing.T) {
	b := newBroker(t, func(cfg *riverstream.Config) {
		cfg.Listeners[0].Auth = &auth.Config{Mechanisms: []string{auth.Plain, auth.ScramSHA256}}
	})
	creds, ok := store.AsPrincipalStore(b.Store())
	if !ok {
		t.Fatal("the memory backend keeps no credentials")
	}
	for _, mechanism := range []string{auth.Plain, auth.ScramSHA256} {
		cred, err := auth.NewCredential(mechanism, "open-sesame", 0)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := cred.AppendBinary(nil)
		if err := creds.UpsertPrincipal(context.Background(), store.PrincipalCredential{Name: "alice", Mechanism: mechanism, Credential: raw}); err != nil {
			t.Fatal(err)
		}
	}
	served(t, b, nil)
	ctx := context.Background()

	// The mechanisms offered are the listener's.
	c := dial(t, b.KafkaAddr(), nil)
	hs := ask[*kmsg.SASLHandshakeResponse](ctx, t, c, &kmsg.SASLHandshakeRequest{Version: 1, Mechanism: "SCRAM-SHA-512"})
	if hs.ErrorCode != 33 || len(hs.SupportedMechanisms) != 2 {
		t.Errorf("the handshake: %+v", hs)
	}
	c.Close()

	// PLAIN lets alice in, and nobody without the password.
	c = dial(t, b.KafkaAddr(), nil)
	ask[*kmsg.SASLHandshakeResponse](ctx, t, c, &kmsg.SASLHandshakeRequest{Version: 1, Mechanism: auth.Plain})
	if step := ask[*kmsg.SASLAuthenticateResponse](ctx, t, c, &kmsg.SASLAuthenticateRequest{Version: 2, SASLAuthBytes: []byte("\x00alice\x00open-sesame")}); step.ErrorCode != 0 {
		t.Errorf("PLAIN: error %d, %v", step.ErrorCode, step.ErrorMessage)
	}
	meta := ask[*kmsg.MetadataResponse](ctx, t, c, &kmsg.MetadataRequest{Version: 12})
	if meta.ClusterID == nil || *meta.ClusterID != b.ClusterID() {
		t.Errorf("after authenticating the metadata names cluster %v", meta.ClusterID)
	}
	c2 := dial(t, b.KafkaAddr(), nil)
	ask[*kmsg.SASLHandshakeResponse](ctx, t, c2, &kmsg.SASLHandshakeRequest{Version: 1, Mechanism: auth.Plain})
	if step := ask[*kmsg.SASLAuthenticateResponse](ctx, t, c2, &kmsg.SASLAuthenticateRequest{Version: 2, SASLAuthBytes: []byte("\x00alice\x00wrong")}); step.ErrorCode != 58 {
		t.Errorf("a wrong password: error %d, want 58", step.ErrorCode)
	}
	c2.Close()
	// A connection that asks for anything else first is closed.
	c3 := dial(t, b.KafkaAddr(), nil)
	if _, err := c3.Request(ctx, &kmsg.MetadataRequest{}); err == nil {
		t.Error("a request went through before authenticating")
	}
}

// writeCertificate writes a self-signed certificate for the loopback address
// and its key as PEM files, and returns their paths.
func writeCertificate(t *testing.T, dir string) (certFile, keyFile string) {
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
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

// certificatePool is a pool that trusts the certificate in the file.
func certificatePool(t *testing.T, certFile string) *x509.CertPool {
	t.Helper()
	pemBytes, err := os.ReadFile(certFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("the certificate does not read as PEM")
	}
	return pool
}

// A client of the broker's own authenticates with every mechanism.
func TestBrokerAuthenticatesEveryMechanism(t *testing.T) {
	b := newBroker(t, func(cfg *riverstream.Config) {
		cfg.Listeners[0].Auth = &auth.Config{}
	})
	creds, _ := store.AsPrincipalStore(b.Store())
	for _, mechanism := range auth.Mechanisms {
		cred, err := auth.NewCredential(mechanism, "open-sesame", 0)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := cred.AppendBinary(nil)
		if err := creds.UpsertPrincipal(context.Background(), store.PrincipalCredential{Name: "alice", Mechanism: mechanism, Credential: raw}); err != nil {
			t.Fatal(err)
		}
	}
	served(t, b, nil)
	ctx := context.Background()
	for _, mechanism := range auth.Mechanisms {
		c := dial(t, b.KafkaAddr(), nil)
		if err := c.Authenticate(ctx, kafkaclient.Credentials{Mechanism: mechanism, User: "alice", Password: "open-sesame"}); err != nil {
			t.Errorf("%s: %v", mechanism, err)
		}
		if resp := ask[*kmsg.ApiVersionsResponse](ctx, t, c, &kmsg.ApiVersionsRequest{Version: 3}); resp.ErrorCode != 0 {
			t.Errorf("%s: after authenticating: error %d", mechanism, resp.ErrorCode)
		}
		c.Close()
		// A wrong password is refused.
		c = dial(t, b.KafkaAddr(), nil)
		if err := c.Authenticate(ctx, kafkaclient.Credentials{Mechanism: mechanism, User: "alice", Password: "wrong"}); !stderrors.Is(err, kafkaclient.ErrAuthenticationFailed) {
			t.Errorf("%s: a wrong password: %v, want it refused", mechanism, err)
		}
		c.Close()
	}
	c := dial(t, b.KafkaAddr(), nil)
	if err := c.Authenticate(ctx, kafkaclient.Credentials{Mechanism: "GSSAPI", User: "alice", Password: "x"}); !stderrors.Is(err, kafkaclient.ErrAuthenticationFailed) {
		t.Errorf("a mechanism the broker does not speak: %v", err)
	}
	c.Close()
	c = dial(t, b.KafkaAddr(), nil)
	if err := c.Authenticate(ctx, kafkaclient.Credentials{Mechanism: "X509", User: "alice", Password: "x"}); err == nil {
		t.Error("a mechanism the client does not speak was taken")
	}
}

// A long fetch is let go when the broker closes, rather than holding the
// shutdown for the client's whole wait.
func TestCloseCutsALongFetch(t *testing.T) {
	b := newBroker(t, func(cfg *riverstream.Config) { cfg.Listeners[0].DrainFor = time.Second })
	served(t, b, nil)
	c := dial(t, b.KafkaAddr(), nil)
	ctx := context.Background()
	if resp := ask[*kmsg.CreateTopicsResponse](ctx, t, c, &kmsg.CreateTopicsRequest{Topics: []kmsg.CreateTopicsRequestTopic{{Topic: "waiting", NumPartitions: 1, ReplicationFactor: 1}}}); resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("CreateTopics: error %d", resp.Topics[0].ErrorCode)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = c.Request(context.Background(), &kmsg.FetchRequest{
			Version:       12,
			ReplicaID:     -1,
			MaxWaitMillis: 300000,
			MinBytes:      1,
			Topics:        []kmsg.FetchRequestTopic{{Topic: "waiting", Partitions: []kmsg.FetchRequestTopicPartition{{Partition: 0, FetchOffset: 0}}}},
		})
	}()
	// Let the fetch reach the engine's wait before closing.
	time.Sleep(100 * time.Millisecond)
	started := time.Now()
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("Close took %s with a five-minute fetch in hand", elapsed)
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Error("the fetch did not return after Close")
	}
}

// The operations endpoint takes its token, and asks for it when it is set.
func TestAdminToken(t *testing.T) {
	b := newBroker(t, func(cfg *riverstream.Config) { cfg.Admin.Token = "s3cret" })
	served(t, b, nil)
	addr := b.AdminAddr()
	for name, tc := range map[string]struct {
		header string
		want   int
	}{
		"no token":      {"", http.StatusUnauthorized},
		"bearer token":  {"Authorization: Bearer s3cret", http.StatusOK},
		"admin header":  {"X-Admin-Token: s3cret", http.StatusOK},
		"another token": {"X-Admin-Token: other", http.StatusUnauthorized},
	} {
		t.Run(name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, "http://"+addr+"/healthz", nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.header != "" {
				key, value, _ := strings.Cut(tc.header, ": ")
				req.Header.Set(key, value)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Errorf("status %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}

// Authentication is not authorization: on a listener that authenticates, the
// SCRAM credential APIs belong to the principals it names as administrators.
func TestOnlyAdminPrincipalsManageSCRAM(t *testing.T) {
	b := newBroker(t, func(cfg *riverstream.Config) {
		cfg.Listeners[0].Auth = &auth.Config{Mechanisms: []string{auth.Plain}}
		cfg.Listeners[0].AdminPrincipals = []string{"alice"}
	})
	creds, ok := store.AsPrincipalStore(b.Store())
	if !ok {
		t.Fatal("the test backend keeps no credentials")
	}
	for _, user := range []string{"alice", "bob"} {
		cred, err := auth.NewCredential(auth.Plain, "password", 0)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := cred.AppendBinary(nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := creds.UpsertPrincipal(context.Background(), store.PrincipalCredential{Name: user, Mechanism: auth.Plain, Credential: raw}); err != nil {
			t.Fatal(err)
		}
	}
	served(t, b, nil)

	as := func(user string) *kafkaclient.Client {
		c := dial(t, b.KafkaAddr(), nil)
		if err := c.Authenticate(context.Background(), kafkaclient.Credentials{Mechanism: auth.Plain, User: user, Password: "password"}); err != nil {
			t.Fatalf("authenticate %s: %v", user, err)
		}
		return c
	}
	// Alice may read the credentials.
	if resp := ask[*kmsg.DescribeUserSCRAMCredentialsResponse](context.Background(), t, as("alice"), &kmsg.DescribeUserSCRAMCredentialsRequest{}); resp.ErrorCode != 0 {
		t.Errorf("the administrator was refused: %d, %v", resp.ErrorCode, resp.ErrorMessage)
	}
	// Bob may not, and is told so rather than being silently allowed.
	if resp := ask[*kmsg.DescribeUserSCRAMCredentialsResponse](context.Background(), t, as("bob"), &kmsg.DescribeUserSCRAMCredentialsRequest{}); resp.ErrorCode != 29 {
		t.Errorf("a normal client was let at the credentials: %d", resp.ErrorCode)
	}
	if resp := ask[*kmsg.AlterUserSCRAMCredentialsResponse](context.Background(), t, as("bob"), &kmsg.AlterUserSCRAMCredentialsRequest{
		Deletions: []kmsg.AlterUserSCRAMCredentialsRequestDeletion{{Name: "alice", Mechanism: 1}},
	}); len(resp.Results) != 1 || resp.Results[0].ErrorCode != 29 {
		t.Errorf("a normal client could change a credential: %+v", resp.Results)
	}
}

// A live broker answers /livez even before it is ready, and /readyz only
// while its storage answers.
func TestLiveAndReady(t *testing.T) {
	b := newBroker(t, nil)
	served(t, b, nil)
	for _, path := range []string{"/livez", "/readyz", "/healthz"} {
		resp, err := http.Get("http://" + b.AdminAddr() + path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("%s: status %d", path, resp.StatusCode)
		}
	}
}

// The operations endpoint vacuums a storage that can be vacuumed and says
// how much that gave back, and tells of a storage that cannot be.
func TestAdminVacuum(t *testing.T) {
	// A broker on a file, whose storage can be vacuumed.
	b := newBroker(t, func(cfg *riverstream.Config) {
		cfg.Storage.URL = "sqlite:" + filepath.Join(t.TempDir(), "stream.db")
	})
	served(t, b, nil)
	resp, err := http.Post("http://"+b.AdminAddr()+"/vacuum", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	var answer struct {
		ReclaimedBytes int64 `json:"reclaimed_bytes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		t.Fatalf("the vacuum's answer: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || answer.ReclaimedBytes != 0 {
		t.Errorf("vacuum of an empty storage: %d, %d bytes", resp.StatusCode, answer.ReclaimedBytes)
	}
	// The stats say what the vacuum did and what there is to do again.
	resp, err = http.Get("http://" + b.AdminAddr() + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	var stats struct {
		Maintenance struct {
			Vacuum struct {
				Runs              uint64 `json:"runs"`
				ReclaimableBytes  int64  `json:"reclaimable_bytes"`
				LastReclaimedSize int64  `json:"last_reclaimed_bytes"`
			} `json:"vacuum"`
		} `json:"maintenance"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatalf("stats: %v", err)
	}
	_ = resp.Body.Close()
	if got := stats.Maintenance.Vacuum; got.Runs != 1 || got.ReclaimableBytes != 0 || got.LastReclaimedSize != 0 {
		t.Errorf("the vacuum stats are %+v after one vacuum", got)
	}

	// The memory backend cannot be vacuumed, and the endpoint says so.
	mem := newBroker(t, nil)
	served(t, mem, nil)
	resp, err = http.Post("http://"+mem.AdminAddr()+"/vacuum", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotImplemented {
		t.Errorf("vacuum of a memory storage: status %d, want %d", resp.StatusCode, http.StatusNotImplemented)
	}
}
