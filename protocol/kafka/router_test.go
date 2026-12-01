package kafka

import (
	"slices"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// newServer returns a server over an engine on the in-memory backend, with
// the config a test wants.
func newServer(t *testing.T, cfg Config) *Server {
	t.Helper()
	e, err := engine.New(engine.Config{}, mem.New())
	if err != nil {
		t.Fatalf("engine.New: %v", err)
	}
	s, err := New(cfg, e)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func TestNewFillsInDefaults(t *testing.T) {
	s := newServer(t, Config{ClusterID: "c"})
	cfg := s.Config()
	if cfg.NodeID != 1 || cfg.ClusterID != "c" || cfg.MaxFrameBytes != 100<<20 || cfg.PreAuthMaxFrameBytes != 512<<10 || cfg.IdleTimeout != 10*time.Minute || cfg.Timeout != 30*time.Second || cfg.Logger == nil {
		t.Errorf("the config is %+v", cfg)
	}
	if s.Name() != Name || s.limits.MaxBytes != 100<<20 || s.limits.IdleTimeout != 10*time.Minute || s.limits.Timeout != 30*time.Second {
		t.Errorf("the server is named %q with limits %+v", s.Name(), s.limits)
	}
}

func TestNewRefusesWhatItCannotServe(t *testing.T) {
	e, err := engine.New(engine.Config{}, mem.New())
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		cfg  Config
	}{
		{"a negative node id", Config{NodeID: -1}},
		{"a negative frame limit", Config{MaxFrameBytes: -1}},
		{"a negative pre-authentication limit", Config{PreAuthMaxFrameBytes: -1}},
		{"a negative idle timeout", Config{IdleTimeout: -time.Second}},
		{"a negative timeout", Config{Timeout: -time.Second}},
		{"a pre-authentication limit over the frame limit", Config{MaxFrameBytes: 1 << 10, PreAuthMaxFrameBytes: 1 << 20}},
		{"a negative produce version", Config{MinProduceVersion: -1}},
		{"a produce version past the newest", Config{MinProduceVersion: 13}},
		{"a negative fetch version", Config{MinFetchVersion: -1}},
		{"a fetch version past the newest", Config{MinFetchVersion: 13}},
	}
	for _, c := range cases {
		if _, err := New(c.cfg, e); err == nil {
			t.Errorf("%s: New did not refuse the config", c.name)
		}
	}
	if _, err := New(Config{}, nil); err == nil {
		t.Error("New did not refuse no engine")
	}
}

// ApiVersions is made from the routes: every request answered, by key, with
// the versions it is answered in.
func TestApiVersionsAreTheRoutes(t *testing.T) {
	s := newServer(t, Config{})
	keys := make([]kmsg.Key, 0, len(s.routes))
	for key := range s.routes {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	if len(s.apiKeys) != len(keys) {
		t.Fatalf("%d routes make %d keys", len(keys), len(s.apiKeys))
	}
	for i, key := range keys {
		rt := s.routes[key]
		if got := s.apiKeys[i]; got.ApiKey != int16(key) || got.MinVersion != rt.min || got.MaxVersion != rt.max {
			t.Errorf("route %s is %d to %d, and ApiVersions says %+v", kmsg.NameForKey(int16(key)), rt.min, rt.max, got)
		}
		if rt.key != key || rt.handle == nil || rt.newRequest() == nil {
			t.Errorf("route %s is not whole", kmsg.NameForKey(int16(key)))
		}
	}
	// The answer to a version the broker does not speak names the one
	// ApiVersions range there is, with its body in the version every client
	// reads, as Kafka writes it.
	unsupported, ok := s.unsupportedVersions().(*kmsg.ApiVersionsResponse)
	if !ok || unsupported.Version != 0 || unsupported.ErrorCode != 35 || len(unsupported.ApiKeys) != 1 || unsupported.ApiKeys[0].ApiKey != int16(kmsg.ApiVersions) {
		t.Errorf("the unsupported-version answer is %+v", unsupported)
	}
}

// A version is written the flexible way from the first version that is, and
// a version beyond what the broker answers is taken after the latest.
func TestRouteVersions(t *testing.T) {
	s := newServer(t, Config{})
	cases := []struct {
		key      kmsg.Key
		version  int16
		ok       bool
		flexible bool
	}{
		{kmsg.ApiVersions, 0, true, false},
		{kmsg.ApiVersions, 2, true, false},
		{kmsg.ApiVersions, 3, true, true},
		{kmsg.ApiVersions, 4, true, true},
		{kmsg.ApiVersions, 9, false, true},
		{kmsg.ApiVersions, -1, false, false},
		{kmsg.Metadata, 8, true, false},
		{kmsg.Metadata, 9, true, true},
		{kmsg.Metadata, 13, false, true},
		{kmsg.Produce, 0, true, false},
		{kmsg.Produce, 2, true, false},
		{kmsg.Produce, 3, true, false},
		{kmsg.Produce, 8, true, false},
		{kmsg.Produce, 9, true, true},
		{kmsg.SASLHandshake, 1, true, false},
		{kmsg.SASLHandshake, 7, false, false},
		{kmsg.SASLAuthenticate, 0, true, false},
		{kmsg.SASLAuthenticate, 2, true, true},
		{kmsg.SASLAuthenticate, 9, false, true},
		{kmsg.Fetch, 0, true, false},
		{kmsg.Fetch, 3, true, false},
		{kmsg.Fetch, 4, true, false},
		{kmsg.Fetch, 12, true, true},
		{kmsg.Fetch, 13, false, true},
	}
	for _, c := range cases {
		rt := s.routes[c.key]
		if rt == nil {
			t.Errorf("%s has no route", kmsg.NameForKey(int16(c.key)))
			continue
		}
		if rt.versionOK(c.version) != c.ok || rt.isFlexible(c.version) != c.flexible {
			t.Errorf("%s version %d: answered %t, flexible %t; want %t and %t", kmsg.NameForKey(int16(c.key)), c.version, rt.versionOK(c.version), rt.isFlexible(c.version), c.ok, c.flexible)
		}
	}
	// What the route says of a version is what kmsg writes.
	for key, rt := range s.routes {
		for v := rt.min; v <= rt.max; v++ {
			q := rt.newRequest()
			q.SetVersion(v)
			if q.IsFlexible() != rt.isFlexible(v) {
				t.Errorf("%s version %d: kmsg says flexible %t, the route %t", kmsg.NameForKey(int16(key)), v, q.IsFlexible(), rt.isFlexible(v))
			}
		}
	}
}
