package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The log lines of a serving broker that say where it listens, and what it
// presents as.
var (
	kafkaAddrLine = regexp.MustCompile(`msg=listener .*addr=(127\.0\.0\.1:\d+)`)
	adminAddrLine = regexp.MustCompile(`msg="operations endpoint" addr=(127\.0\.0\.1:\d+)`)
	clusterLine   = regexp.MustCompile(`cluster=(\S+)`)
)

// serving is "riverstream serve" running for a test.
type serving struct {
	cancel   context.CancelFunc
	logs     syncBuffer
	done     chan error
	stopOnce sync.Once
}

// syncBuffer is a buffer written by the broker and read by the test, each on
// its own goroutine.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

// runServe runs "riverstream serve" with the arguments until stop is called.
func runServe(t *testing.T, args ...string) *serving {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &serving{cancel: cancel, done: make(chan error, 1)}
	go func() { s.done <- dispatch(ctx, append([]string{"serve"}, args...), io.Discard, &s.logs) }()
	t.Cleanup(func() { s.stop(t) })
	return s
}

// stop has the broker stop, and fails the test unless it ended well. It is
// safe to call more than once.
func (s *serving) stop(t *testing.T) {
	t.Helper()
	s.stopOnce.Do(func() {
		s.cancel()
		select {
		case err := <-s.done:
			if err != nil {
				t.Errorf("serve returned %v when stopped:\n%s", err, s.logs.String())
			}
		case <-time.After(10 * time.Second):
			t.Errorf("serve did not return when stopped:\n%s", s.logs.String())
		}
	})
}

// await waits until the logs say what the regexp does, and returns what its
// first group matched.
func (s *serving) await(t *testing.T, re *regexp.Regexp) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if found := re.FindStringSubmatch(s.logs.String()); found != nil {
			return found[1]
		}
		select {
		case err := <-s.done:
			t.Fatalf("serve returned %v before saying %v:\n%s", err, re, s.logs.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("serve did not say %v:\n%s", re, s.logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestServe(t *testing.T) {
	storage := "sqlite:" + filepath.Join(t.TempDir(), "riverstream.db")
	s := runServe(t, "-storage", storage, "-addr", "127.0.0.1:0", "-admin-addr", "127.0.0.1:0")
	kafkaAddr := s.await(t, kafkaAddrLine)
	adminAddr := s.await(t, adminAddrLine)
	cluster := s.await(t, clusterLine)
	// What came from the command line is told of at start.
	if !strings.Contains(s.logs.String(), `overridden="[-storage -addr -admin-addr]"`) {
		t.Errorf("the start did not tell of the overrides:\n%s", s.logs.String())
	}

	// A client is served, and the operations endpoint answers.
	ctx := context.Background()
	c, err := kafkaclient.Dial(ctx, kafkaAddr)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Request(ctx, &kmsg.MetadataRequest{Version: 12})
	if err != nil {
		t.Fatal(err)
	}
	_ = c.Close()
	if meta := resp.(*kmsg.MetadataResponse); meta.ClusterID == nil || *meta.ClusterID != cluster {
		t.Errorf("the metadata names cluster %v, where the broker logs %q", meta.ClusterID, cluster)
	}
	health, err := http.Get("http://" + adminAddr + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(health.Body)
	_ = health.Body.Close()
	if health.StatusCode != http.StatusOK || strings.TrimSpace(string(body)) != "ok" {
		t.Errorf("healthz: %d %q", health.StatusCode, body)
	}

	// Stopped, and started again over the same storage: the same cluster.
	s.stop(t)
	if !strings.Contains(s.logs.String(), "riverstream stopped") {
		t.Errorf("the broker did not say it stopped:\n%s", s.logs.String())
	}
	again := runServe(t, "-storage", storage, "-addr", "127.0.0.1:0")
	if got := again.await(t, clusterLine); got != cluster {
		t.Errorf("the second start presents as cluster %q, where the first was %q", got, cluster)
	}
}

// The configuration comes from the environment and a file too, with the
// command line having the last word.
func TestServeConfiguration(t *testing.T) {
	storage := "sqlite:" + filepath.Join(t.TempDir(), "riverstream.db")
	t.Setenv("RIVERSTREAM_STORAGE", storage)
	t.Setenv("RIVERSTREAM_ADMIN_ADDR", "127.0.0.1:0")
	// The file names the listener, on a port taken to be free, and has
	// nothing logged under warn: which says the file was read, as the
	// default is info.
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	kafkaAddr := free.Addr().String()
	_ = free.Close()
	file := filepath.Join(t.TempDir(), "broker.yaml")
	yaml := "cluster_id: from-file\nlog:\n  level: warn\nlisteners:\n  - addr: " + kafkaAddr + "\n"
	if err := os.WriteFile(file, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	s := runServe(t, "-config", file, "-admin-addr", "127.0.0.1:0")

	// Served over the storage the environment named, at the address the
	// file named, as the cluster the file named.
	ctx := context.Background()
	deadline := time.Now().Add(10 * time.Second)
	for {
		c, err := kafkaclient.Dial(ctx, kafkaAddr)
		if err == nil {
			resp, err := c.Request(ctx, &kmsg.MetadataRequest{Version: 12})
			_ = c.Close()
			if err == nil {
				if meta := resp.(*kmsg.MetadataResponse); meta.ClusterID == nil || *meta.ClusterID != "from-file" {
					t.Errorf("the metadata names cluster %v, want the file's", meta.ClusterID)
				}
				break
			}
		}
		select {
		case err := <-s.done:
			t.Fatalf("serve returned %v before serving:\n%s", err, s.logs.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the broker at %s does not answer: %v\n%s", kafkaAddr, err, s.logs.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Nothing was logged: the file's level holds over the default.
	if s.logs.Len() != 0 {
		t.Errorf("the start was logged at warn:\n%s", s.logs.String())
	}
	s.stop(t)
	if s.logs.Len() != 0 {
		t.Errorf("the stop was logged at warn:\n%s", s.logs.String())
	}

	// A mistake is said as usage, and nothing is served.
	for _, args := range [][]string{{"serve", "extra"}, {"serve", "-addr", "300.1.1.1:9092"}, {"serve", "-log-level", "loud"}, {"serve", "-config", "no-such-file.yaml"}} {
		var out, errOut bytes.Buffer
		if err := dispatch(context.Background(), args, &out, &errOut); err == nil {
			t.Errorf("%q was served", args)
		}
	}
}

// A configuration file names the storage by the backend's name, with the
// backend's settings under it, and the broker serves from it: the operations
// endpoint says the storage as the URL the broker was given for it.
func TestServeNamesTheBackendInItsFile(t *testing.T) {
	dir := filepath.ToSlash(filepath.Join(t.TempDir(), "stream"))
	file := filepath.Join(t.TempDir(), "broker.yaml")
	yaml := "storage:\n  backend: pebble\n  pebble:\n    dir: " + dir + "\n    sync: true\ncluster_id: named-in-file\n"
	if err := os.WriteFile(file, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	s := runServe(t, "-config", file, "-addr", "127.0.0.1:0", "-admin-addr", "127.0.0.1:0")
	defer s.stop(t)
	kafkaAddr := s.await(t, kafkaAddrLine)
	adminAddr := s.await(t, adminAddrLine)

	ctx := context.Background()
	c, err := kafkaclient.Dial(ctx, kafkaAddr)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := c.Request(ctx, &kmsg.MetadataRequest{Version: 12})
	_ = c.Close()
	if err != nil {
		t.Fatal(err)
	}
	if meta := resp.(*kmsg.MetadataResponse); meta.ClusterID == nil || *meta.ClusterID != "named-in-file" {
		t.Errorf("the metadata names cluster %v, want the file's", meta.ClusterID)
	}
	stats, err := http.Get("http://" + adminAddr + "/stats")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(stats.Body)
	_ = stats.Body.Close()
	if want := "\"storage\": \"pebble:" + dir + "?sync=true\""; stats.StatusCode != http.StatusOK || !strings.Contains(string(body), want) {
		t.Errorf("stats: %d %s; want it to say %s", stats.StatusCode, body, want)
	}
}
