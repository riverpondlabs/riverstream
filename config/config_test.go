package config

import (
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream"
	"github.com/riverpondlabs/riverstream/record"
)

// env is the environment of a test, with nothing in it unless a test puts
// it there.
type env map[string]string

func (e env) lookup(name string) (string, bool) {
	v, ok := e[name]
	return v, ok
}

// withFile writes the configuration to a file and returns a Flags naming it.
func withFile(t *testing.T, yaml string) Flags {
	t.Helper()
	path := filepath.Join(t.TempDir(), "riverstream.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	return Flags{Config: path}
}

func TestLoadDefaults(t *testing.T) {
	l, err := Load(Flags{}, env{}.lookup)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg, err := l.Broker()
	if err != nil {
		t.Fatalf("Broker: %v", err)
	}
	if l.Source != "" || len(l.Overridden) != 0 {
		t.Errorf("a source %q and overrides %q came from nowhere", l.Source, l.Overridden)
	}
	if cfg.Storage.URL != "sqlite:riverstream.db" || cfg.ClusterID != "" || cfg.NodeID == nil || *cfg.NodeID != 1 || cfg.Admin.Addr != "" || cfg.Logger != nil {
		t.Errorf("the config is %+v", cfg)
	}
	if len(cfg.Listeners) != 1 || cfg.Listeners[0].Name != "kafka" || cfg.Listeners[0].Addr != "127.0.0.1:9092" || cfg.Listeners[0].MaxConnections != riverstream.DefaultMaxConnections || cfg.Listeners[0].TLS != nil || cfg.Listeners[0].Auth != nil {
		t.Errorf("the listeners are %+v", cfg.Listeners)
	}
	// The engine's settings are its defaults, as a broker made with
	// DefaultConfig has them.
	if cfg.Engine != riverstream.DefaultConfig().Engine {
		t.Errorf("the engine is %+v, want the engine's defaults %+v", cfg.Engine, riverstream.DefaultConfig().Engine)
	}
}

func TestLoadFile(t *testing.T) {
	flags := withFile(t, `
storage:
  url: sqlite:/var/lib/riverstream/db
cluster_id: a-cluster
node_id: 7
listeners:
  - name: clients
    addr: 0.0.0.0:9092
    advertised: broker:9092
    max_connections: 100
    tls:
      cert: /etc/riverstream/tls.crt
      key: /etc/riverstream/tls.key
    auth:
      mechanisms: [SCRAM-SHA-512]
  - name: local
    addr: 127.0.0.1:9093
kafka:
  min_produce_version: 3
  min_fetch_version: 4
  default_partitions: 3
  auto_create_topics: true
  auto_create_on_produce: true
  max_message_bytes: 1048576
  retention: 24h
  timestamp_type: LogAppendTime
  max_timestamp_skew: 30m
  max_timestamp_lag: 15m
admin:
  addr: 127.0.0.1:9100
log:
  level: warn
`)
	l, err := Load(flags, env{}.lookup)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg, err := l.Broker()
	if err != nil {
		t.Fatalf("Broker: %v", err)
	}
	if l.Source != flags.Config {
		t.Errorf("the source is %q", l.Source)
	}
	if cfg.Storage.URL != "sqlite:/var/lib/riverstream/db" || cfg.ClusterID != "a-cluster" || cfg.NodeID == nil || *cfg.NodeID != 7 {
		t.Errorf("the config is %+v", cfg)
	}
	if cfg.Engine.DefaultPartitions != 3 || !cfg.Engine.AutoCreateStreams || !cfg.Engine.AutoCreateStreamsOnProduce || cfg.Engine.MaxMessageBytes != 1048576 || cfg.Engine.Retention != 24*time.Hour || cfg.Engine.TimestampType != record.LogAppendTime || cfg.Engine.MaxTimestampSkew != 30*time.Minute || cfg.Engine.MaxTimestampLag != 15*time.Minute {
		t.Errorf("the engine is %+v", cfg.Engine)
	}
	clients := cfg.Listeners[0]
	if len(cfg.Listeners) != 2 || clients.Name != "clients" || clients.Addr != "0.0.0.0:9092" || clients.Advertised != "broker:9092" || clients.MaxConnections != 100 || clients.TLS == nil || clients.TLS.CertFile != "/etc/riverstream/tls.crt" || clients.TLS.KeyFile != "/etc/riverstream/tls.key" || clients.Auth == nil || strings.Join(clients.Auth.Mechanisms, " ") != "SCRAM-SHA-512" {
		t.Errorf("the first listener is %+v with TLS %+v and auth %+v", clients, clients.TLS, clients.Auth)
	}
	local := cfg.Listeners[1]
	if local.Name != "local" || local.Addr != "127.0.0.1:9093" || local.TLS != nil || local.Auth != nil {
		t.Errorf("the second listener is %+v", local)
	}
	if cfg.Admin.Addr != "127.0.0.1:9100" {
		t.Errorf("the endpoint is at %q", cfg.Admin.Addr)
	}
	if cfg.Kafka.MinProduceVersion != 3 || cfg.Kafka.MinFetchVersion != 4 {
		t.Errorf("the Kafka protocol is %+v", cfg.Kafka)
	}
	if level, err := l.Level(); err != nil || level != slog.LevelWarn {
		t.Errorf("Level() = %v, %v; want warn", level, err)
	}
}

func TestLoadOverrides(t *testing.T) {
	// The file says one thing, the environment another, and the command
	// line a third: the last word is the command line's.
	flags := withFile(t, `
storage:
  url: memory://
cluster_id: from-file
log:
  level: debug
`)
	flags.Storage, flags.LogLevel = "sqlite:flag.db", "error"
	vars := env{EnvStorage: "sqlite:env.db", EnvAddr: "0.0.0.0:0", EnvClusterID: "from-env", EnvLogLevel: "warn", EnvAdminAddr: "127.0.0.1:0"}
	l, err := Load(flags, vars.lookup)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg, err := l.Broker()
	if err != nil {
		t.Fatalf("Broker: %v", err)
	}
	if cfg.Storage.URL != "sqlite:flag.db" || cfg.ClusterID != "from-env" || cfg.Admin.Addr != "127.0.0.1:0" {
		t.Errorf("the config is %+v", cfg.Storage)
	}
	if level, err := l.Level(); err != nil || level != slog.LevelError {
		t.Errorf("Level() = %v, %v; want error", level, err)
	}
	// The address of the one listener comes from the environment, as the
	// file names none.
	if cfg.Listeners[0].Addr != "0.0.0.0:0" {
		t.Errorf("the listener is at %q", cfg.Listeners[0].Addr)
	}
	// What was set is named, in the order it was applied.
	if want := []string{"-storage", EnvAddr, EnvAdminAddr, EnvClusterID, "-log-level"}; strings.Join(l.Overridden, " ") != strings.Join(want, " ") {
		t.Errorf("the overrides are %q, want %q", l.Overridden, want)
	}
	// An address from the command line is the listener's too.
	flags.Addr = "127.0.0.1:1"
	l, _ = Load(flags, vars.lookup)
	if cfg, _ := l.Broker(); cfg.Listeners[0].Addr != "127.0.0.1:1" {
		t.Errorf("the listener is at %q", cfg.Listeners[0].Addr)
	}
	// An address from the command line overrides the first listener the
	// file names, as every other override does.
	named := withFile(t, "listeners:\n  - addr: 127.0.0.1:9\n  - addr: 127.0.0.1:10\n")
	named.Addr = "127.0.0.1:1"
	l, _ = Load(named, vars.lookup)
	if cfg, _ := l.Broker(); cfg.Listeners[0].Addr != "127.0.0.1:1" || cfg.Listeners[1].Addr != "127.0.0.1:10" || len(cfg.Listeners) != 2 {
		t.Errorf("the listeners are %+v", cfg.Listeners)
	}
}

// A listener the file names without a limit on its connections has the
// default one, and one named with zero has none.
func TestAListenerHasTheDefaultLimitOnItsConnections(t *testing.T) {
	l, err := Load(withFile(t, "listeners:\n  - addr: 127.0.0.1:19999\n  - addr: 127.0.0.1:19998\n    max_connections: 0\n"), env{}.lookup)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg, err := l.Broker()
	if err != nil {
		t.Fatalf("Broker: %v", err)
	}
	want := []int{riverstream.DefaultMaxConnections, 0}
	if len(cfg.Listeners) != len(want) {
		t.Fatalf("the broker has %d listeners, want %d", len(cfg.Listeners), len(want))
	}
	for i, limit := range want {
		if cfg.Listeners[i].MaxConnections != limit {
			t.Errorf("listener %d takes %d connections, want %d", i, cfg.Listeners[i].MaxConnections, limit)
		}
	}
}

// A file names who timestamps records as Kafka's log.message.timestamp.type
// does, and one that says nothing leaves it to the engine's default.
func TestTheFileNamesTheTimestampType(t *testing.T) {
	for name, tc := range map[string]struct {
		yaml string
		want record.TimestampType
	}{
		"LogAppendTime": {"kafka:\n  timestamp_type: LogAppendTime\n", record.LogAppendTime},
		"CreateTime":    {"kafka:\n  timestamp_type: CreateTime\n", record.CreateTime},
		"nothing":       {"kafka:\n  default_partitions: 3\n", record.CreateTime},
	} {
		t.Run(name, func(t *testing.T) {
			l, err := Load(withFile(t, tc.yaml), env{}.lookup)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			cfg, err := l.Broker()
			if err != nil {
				t.Fatalf("Broker: %v", err)
			}
			if cfg.Engine.TimestampType != tc.want {
				t.Errorf("the engine's timestamp type is %v, want %v", cfg.Engine.TimestampType, tc.want)
			}
		})
	}
}

// A limit of zero in the file is the engine's zero, which takes its default,
// and the default is no limit. A topic that would take no record from ahead
// or from behind sets its own message.timestamp.after.max.ms or
// message.timestamp.before.max.ms to 0.
func TestAZeroTimestampLimitInAFileIsTheDefault(t *testing.T) {
	l, err := Load(withFile(t, "kafka:\n  max_timestamp_skew: 0s\n  max_timestamp_lag: 0s\n"), env{}.lookup)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg, err := l.Broker()
	if err != nil {
		t.Fatalf("Broker: %v", err)
	}
	if cfg.Engine.MaxTimestampSkew != 0 || cfg.Engine.MaxTimestampLag != 0 {
		t.Errorf("the engine's skew is %s and its lag %s, want both zero, which is the default", cfg.Engine.MaxTimestampSkew, cfg.Engine.MaxTimestampLag)
	}
}

func TestLoadRefuses(t *testing.T) {
	cases := map[string]string{
		"a field there is no such thing as": "nope: 1\n",
		"a value of the wrong kind":         "storage: 3\n",
		"a level that is not one":           "log:\n  level: loud\n",
		"storage of nothing":                "storage:\n  url: \"\"\n",
		"a timestamp type that is not one":  "kafka:\n  timestamp_type: ReceiveTime\n",
	}
	for name, yaml := range cases {
		l, err := Load(withFile(t, yaml), env{}.lookup)
		if err == nil {
			if _, err = l.Broker(); err == nil {
				t.Errorf("%s: the configuration was taken", name)
			}
		}
	}
	// A file there is not.
	if _, err := Load(Flags{Config: filepath.Join(t.TempDir(), "missing.yaml")}, env{}.lookup); err == nil {
		t.Error("a missing file was read")
	}
	// The file at the default path is read when it is there, and
	// -config names another.
	t.Chdir(t.TempDir())
	if l, err := Load(Flags{}, env{}.lookup); err != nil || l.Source != "" {
		t.Errorf("with no file around: %v, source %q", err, l.Source)
	}
	if err := os.WriteFile(DefaultPath, []byte("cluster_id: here\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	l, err := Load(Flags{}, env{}.lookup)
	if err != nil || l.Source != DefaultPath || l.File.ClusterID != "here" {
		t.Errorf("the default path: %v, %+v", err, l)
	}
	// An empty variable is no variable, and the file is read still.
	l, err = Load(Flags{}, env{EnvConfig: ""}.lookup)
	if err != nil || l.Source != DefaultPath {
		t.Errorf("an empty RIVERSTREAM_CONFIG: %v, source %q", err, l.Source)
	}
	if l, err = Load(Flags{}, env{EnvConfig: "elsewhere.yaml"}.lookup); err == nil {
		t.Errorf("a file named by the environment and not there was read: %+v", l)
	}
}

// A file names the storage either as a URL or as a backend by its name,
// with its settings under the key of its name. The broker opens a URL, so
// the latter is said as one, and only the named backend's settings are.
func TestLoadStorageByBackend(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "stream")
	yaml := `
storage:
  backend: pebble
  pebble:
    dir: ` + dir + `
    sync: true
    cache: 64MiB
    memtable: 16777216
  sqlite:
    path: /nowhere/else.db
    synchronous: full
`
	l, err := Load(withFile(t, yaml), env{}.lookup)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := "pebble:" + filepath.ToSlash(dir) + "?cache=64MiB&memtable=16777216&sync=true"
	// A size is a number of bytes as much as a number with a unit, and the
	// settings of a backend that is not named are nobody's.
	if at, err := l.StorageURL(); err != nil || at != want {
		t.Errorf("StorageURL = %q, %v; want %q", at, err, want)
	}
	if cfg, err := l.Broker(); err != nil || cfg.Storage.URL != want {
		t.Errorf("the broker is told of the storage %q, %v; want %q", cfg.Storage.URL, err, want)
	}

	// The SQLite backend's settings, each as its URL's option.
	yaml = `
storage:
  backend: sqlite
  sqlite:
    path: /var/lib/riverstream/db
    busy_timeout: 2s
    synchronous: full
    max_open_conns: 4
    max_open_streams: 16
    stream_idle_timeout: 90s
`
	l, err = Load(withFile(t, yaml), env{}.lookup)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	// A duration is said as a URL says it: 90s is 1m30s.
	if at, err := l.StorageURL(); err != nil || at != "sqlite:/var/lib/riverstream/db?busy_timeout=2s&max_open_conns=4&max_open_streams=16&stream_idle_timeout=1m30s&synchronous=full" {
		t.Errorf("the storage is %q, %v; want the URL with each setting as its option", at, err)
	}
	// A backend with nothing said of it is opened as its defaults have it,
	// and the one in memory is named and nothing more.
	for backend, path := range map[string]string{"sqlite": "/var/lib/riverstream/db", "pebble": dir} {
		l, err = Load(withFile(t, "storage:\n  backend: "+backend+"\n  "+backend+":\n    "+map[string]string{"sqlite": "path", "pebble": "dir"}[backend]+": "+path+"\n"), env{}.lookup)
		if err != nil {
			t.Fatalf("Load %s: %v", backend, err)
		}
		if at, err := l.StorageURL(); err != nil || at != backend+":"+filepath.ToSlash(path) {
			t.Errorf("the %s storage is %q, %v; want %q", backend, at, err, backend+":"+filepath.ToSlash(path))
		}
	}
	if l, err = Load(withFile(t, "storage:\n  backend: memory\n"), env{}.lookup); err != nil {
		t.Fatal(err)
	}
	if at, err := l.StorageURL(); err != nil || at != "memory://" {
		t.Errorf("the memory storage is %q, %v; want memory://", at, err)
	}

	// A URL from the environment or the command line is the whole of the
	// storage, in place of the backend the file named, and is told of.
	vars := env{EnvStorage: "memory://"}
	l, err = Load(withFile(t, yaml), vars.lookup)
	if err != nil {
		t.Fatal(err)
	}
	if at, err := l.StorageURL(); err != nil || at != "memory://" || l.File.Storage.Backend != "" || len(l.Overridden) != 1 || l.Overridden[0] != EnvStorage {
		t.Errorf("with the environment's URL: %q, %v, %+v, %q", at, err, l.File.Storage, l.Overridden)
	}
	flags := withFile(t, yaml)
	flags.Storage = "sqlite:flag.db"
	l, err = Load(flags, vars.lookup)
	if err != nil {
		t.Fatal(err)
	}
	if at, err := l.StorageURL(); err != nil || at != "sqlite:flag.db" || len(l.Overridden) != 1 || l.Overridden[0] != "-storage" {
		t.Errorf("with the command line's URL: %q, %v, %+v, %q", at, err, l.File.Storage, l.Overridden)
	}
}

// A storage that is not one is refused: a URL and a backend written
// together, a backend there is not, one named without where it is kept, and
// a setting of a kind it is not.
func TestLoadRefusesAStorageThatIsNotOne(t *testing.T) {
	cases := map[string]string{
		"a URL beside a backend": "storage:\n  url: memory://\n  backend: pebble\n  pebble:\n    dir: /x\n",
		"a backend there is not": "storage:\n  backend: rocksdb\n",
		"sqlite without a path":  "storage:\n  backend: sqlite\n",
		"pebble without a dir":   "storage:\n  backend: pebble\n",
		"a size that is not one": "storage:\n  backend: pebble\n  pebble:\n    dir: /x\n    cache: true\n",
		"a setting there is not": "storage:\n  backend: pebble\n  pebble:\n    dir: /x\n    flush: true\n",
	}
	for name, yaml := range cases {
		l, err := Load(withFile(t, yaml), env{}.lookup)
		if err == nil {
			if _, err = l.StorageURL(); err == nil {
				t.Errorf("%s: the storage was taken", name)
			}
		}
	}
	// A URL equal to the default's beside a backend is the default still,
	// and the backend is taken.
	l, err := Load(withFile(t, "storage:\n  url: sqlite:riverstream.db\n  backend: memory\n"), env{}.lookup)
	if err != nil {
		t.Fatal(err)
	}
	if at, err := l.StorageURL(); err != nil || at != "memory://" {
		t.Errorf("the default's URL beside a backend: %q, %v; want the backend's, memory://", at, err)
	}
}

// TestEveryFileFieldReachesTheBroker has every field a configuration file
// can name find its way into the broker's config, so that a field added to
// File is never left unmapped by Broker.
//
// The test sets every field of File to a value unlike its default, and
// checks that the broker's config says so back. A field of File that Broker
// forgets is found here, and not by a user wondering why a setting does
// nothing.
func TestEveryFileFieldReachesTheBroker(t *testing.T) {
	loaded := &Loaded{File: File{
		Storage:   Storage{URL: "sqlite:/tmp/every-field.db"},
		ClusterID: "every-field-cluster",
		NodeID:    ptrTo(int32(7)),
		Engine: Engine{
			Coordinator: Coordinator{EmptyGroupTTL: ptrTo(30 * time.Minute), MaxRebalanceTimeout: ptrTo(2 * time.Minute)},
		},
		Listeners: []Listener{{
			Name:            "every-field",
			Protocol:        "kafka",
			Addr:            "127.0.0.1:19999",
			Advertised:      "every-field:19999",
			MaxConnections:  ptrTo(77),
			TLS:             &TLS{Cert: "/tmp/every-field.crt", Key: "/tmp/every-field.key"},
			Auth:            &Auth{Mechanisms: []string{"PLAIN"}},
			AdminPrincipals: []string{"alice"},
		}},
		Kafka: Kafka{
			MinProduceVersion:   3,
			MinFetchVersion:     4,
			DefaultPartitions:   ptrTo(int32(11)),
			AutoCreateTopics:    ptrTo(true),
			AutoCreateOnProduce: ptrTo(true),
			MaxMessageBytes:     ptrTo(12345),
			Retention:           ptrTo(9 * time.Hour),
			TimestampType:       "LogAppendTime",
			MaxTimestampSkew:    ptrTo(30 * time.Minute),
			MaxTimestampLag:     ptrTo(15 * time.Minute),
		},
		Admin: Admin{Addr: "127.0.0.1:19998", Token: "every-field-token"},
		Log:   Log{Level: "debug"},
	}}
	cfg, err := loaded.Broker()
	if err != nil {
		t.Fatalf("Broker: %v", err)
	}

	checks := []struct {
		what string
		got  any
		want any
	}{
		{"Storage.URL", cfg.Storage.URL, "sqlite:/tmp/every-field.db"},
		{"ClusterID", cfg.ClusterID, "every-field-cluster"},
		{"NodeID", *cfg.NodeID, int32(7)},
		{"Engine.DefaultPartitions", cfg.Engine.DefaultPartitions, int32(11)},
		{"Engine.AutoCreateStreams", cfg.Engine.AutoCreateStreams, true},
		{"Engine.AutoCreateStreamsOnProduce", cfg.Engine.AutoCreateStreamsOnProduce, true},
		{"Engine.MaxMessageBytes", cfg.Engine.MaxMessageBytes, 12345},
		{"Engine.Retention", cfg.Engine.Retention, 9 * time.Hour},
		{"Engine.TimestampType", cfg.Engine.TimestampType, record.LogAppendTime},
		{"Engine.MaxTimestampSkew", cfg.Engine.MaxTimestampSkew, 30 * time.Minute},
		{"Engine.MaxTimestampLag", cfg.Engine.MaxTimestampLag, 15 * time.Minute},
		{"Engine.Coordinator.EmptyGroupTTL", cfg.Engine.Coordinator.EmptyGroupTTL, 30 * time.Minute},
		{"Engine.Coordinator.MaxRebalanceTimeout", cfg.Engine.Coordinator.MaxRebalanceTimeout, 2 * time.Minute},
		{"Kafka.MinProduceVersion", cfg.Kafka.MinProduceVersion, int16(3)},
		{"Kafka.MinFetchVersion", cfg.Kafka.MinFetchVersion, int16(4)},
		{"Admin.Addr", cfg.Admin.Addr, "127.0.0.1:19998"},
		{"Admin.Token", cfg.Admin.Token, "every-field-token"},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.what, c.got, c.want)
		}
	}
	if len(cfg.Listeners) != 1 {
		t.Fatalf("the broker has %d listeners, want 1", len(cfg.Listeners))
	}
	l := cfg.Listeners[0]
	if l.Name != "every-field" || l.Addr != "127.0.0.1:19999" || l.Advertised != "every-field:19999" || l.MaxConnections != 77 {
		t.Errorf("the listener is %+v", l)
	}
	if l.TLS == nil || l.TLS.CertFile != "/tmp/every-field.crt" || l.TLS.KeyFile != "/tmp/every-field.key" {
		t.Errorf("the listener's TLS is %+v", l.TLS)
	}
	if l.Auth == nil || len(l.Auth.Mechanisms) != 1 || l.Auth.Mechanisms[0] != "PLAIN" {
		t.Errorf("the listener's auth is %+v", l.Auth)
	}
	if len(l.AdminPrincipals) != 1 || l.AdminPrincipals[0] != "alice" {
		t.Errorf("the listener's admin principals are %+v", l.AdminPrincipals)
	}
	if level := loaded.File.Log.Level; level != "debug" {
		t.Errorf("the log level is %q, want debug", level)
	}
	if level, err := loaded.Level(); err != nil || level != slog.LevelDebug {
		t.Errorf("Level() = %v, %v; want debug", level, err)
	}

	// The storage's other way of being said: a backend by its name, with
	// every setting under it. Each backend is named in turn, as only the
	// named one's settings are read.
	for backend, c := range map[string]struct {
		storage Storage
		want    string
	}{
		"sqlite": {Storage{Backend: "sqlite", SQLite: SQLite{Path: "/tmp/every-field.db", BusyTimeout: ptrTo(2 * time.Second), Synchronous: "full", MaxOpenConns: ptrTo(4), MaxOpenStreams: ptrTo(16), StreamIdleTimeout: ptrTo(time.Duration(0))}},
			"sqlite:/tmp/every-field.db?busy_timeout=2s&max_open_conns=4&max_open_streams=16&stream_idle_timeout=0s&synchronous=full"},
		"pebble": {Storage{Backend: "pebble", Pebble: Pebble{Dir: "/tmp/every-field-stream", Sync: true, Cache: "64MiB", MemTable: "1GiB"}},
			"pebble:/tmp/every-field-stream?cache=64MiB&memtable=1GiB&sync=true"},
	} {
		cfg, err := (&Loaded{File: File{Storage: c.storage}}).Broker()
		if err != nil || cfg.Storage.URL != c.want {
			t.Errorf("the %s backend named by its name opens %q, %v; want %q", backend, cfg.Storage.URL, err, c.want)
		}
	}
}

// TestEveryConfigFieldComesFromTheFile has every field of the broker's config
// that a deployment would set be settable from a file, so that a knob added
// to riverstream.Config is not one only a Go caller can turn.
//
// The fields named here are the ones a file can set. A field of Config that
// is not in this list and is not a default-only field is a knob the file
// cannot reach: it is either added to the list once the file can set it, or
// it is left out on purpose, with a reason in the list below.
func TestEveryConfigFieldComesFromTheFile(t *testing.T) {
	// The fields a file sets, by their path into riverstream.Config.
	settable := map[string]bool{
		"Storage.URL":                       true,
		"ClusterID":                         true,
		"NodeID":                            true,
		"Engine.DefaultPartitions":          true,
		"Engine.AutoCreateStreams":          true,
		"Engine.AutoCreateStreamsOnProduce": true,
		"Engine.MaxMessageBytes":            true,
		"Engine.Retention":                  true,
		"Engine.TimestampType":              true,
		"Engine.MaxTimestampSkew":           true,
		"Engine.MaxTimestampLag":            true,
		// The vacuum's pacing, which a deployment sets by its traffic and
		// its disk.
		"Engine.VacuumInterval":   true,
		"Engine.VacuumIdle":       true,
		"Engine.VacuumMinReclaim": true,
		// The coordinator's settings, as far as the file reaches them.
		"Engine.Coordinator.EmptyGroupTTL":       true,
		"Engine.Coordinator.MaxRebalanceTimeout": true,
		// The protocol versions a client may ask in.
		"Kafka.MinProduceVersion": true,
		"Kafka.MinFetchVersion":   true,
		"Admin.Addr":              true,
		"Admin.Token":             true,
	}
	// The fields a file does not set, and why. A whole group is named by
	// its prefix, which covers every leaf under it.
	unsettable := map[string]string{
		"Engine.MaxDecodedBytes":                   "the engine's own limit; a file does not reach it yet",
		"Engine.MaxDecodedBytesPerRequest":         "the engine's own limit; a file does not reach it yet",
		"Engine.MaintenanceInterval":               "the engine's own limit; a file does not reach it yet",
		"Engine.MaxFetchWait":                      "the engine's own limit; a file does not reach it yet",
		"Engine.MaxFetchBytes":                     "the engine's own limit; a file does not reach it yet",
		"Engine.Logger":                            "made from the file's log level",
		"Engine.Coordinator.InitialRebalanceDelay": "the coordinator's own timing; a file does not reach it yet",
		"Engine.Coordinator.MinSessionTimeout":     "the coordinator's own bound; a file does not reach it yet",
		"Engine.Coordinator.MaxSessionTimeout":     "the coordinator's own bound; a file does not reach it yet",
		"Engine.Coordinator.MaxOffsetMetadata":     "the coordinator's own bound; a file does not reach it yet",
		"Engine.Coordinator.Logger":                "made from the file's log level",
		"Kafka":                                    "the protocol's own settings; a file names only its version ranges",
		"Storage.Open":                             "a Go opener, which a file cannot name",
		"Storage.Registry":                         "a Go registry, which a file cannot name",
		"Protocols":                                "a Go map of protocol factories, which a file cannot name",
		"Listeners":                                "made from the file's listeners",
		"Logger":                                   "made from the file's log level",
		"Observer":                                 "an interface a caller implements in Go; a file cannot name one",
	}
	// whyUnset says why a leaf is not set by a file: itself, or the group
	// it is under.
	whyUnset := func(path string) (string, bool) {
		if why, ok := unsettable[path]; ok {
			return why, true
		}
		// The nearest ancestor that is named.
		for cut := strings.LastIndex(path, "."); cut > 0; cut = strings.LastIndex(path[:cut], ".") {
			if why, ok := unsettable[path[:cut]]; ok {
				return why + " (" + path[:cut] + ")", true
			}
		}
		return "", false
	}
	// Every field of riverstream.Config is either set by a file or named
	// here as not set, so that a new one is decided about rather than
	// forgotten.
	var paths []string
	var walk func(prefix string, v reflect.Value)
	walk = func(prefix string, v reflect.Value) {
		for v.Kind() == reflect.Pointer {
			if v.IsNil() {
				// A field left nil is a setting all the same: it is
				// there to be set, and is not the default's value.
				paths = append(paths, prefix)
				return
			}
			v = v.Elem()
		}
		switch v.Kind() {
		case reflect.Struct:
			t := v.Type()
			// A struct with no exported field of its own, such as a
			// logger or an interface's concrete value, is a leaf: what
			// it holds is not a setting.
			exported := false
			for i := range t.NumField() {
				if t.Field(i).IsExported() {
					exported = true
					break
				}
			}
			if !exported {
				paths = append(paths, prefix)
				return
			}
			for i := range t.NumField() {
				name := t.Field(i).Name
				walk(strings.TrimPrefix(prefix+"."+name, "."), v.Field(i))
			}
		case reflect.Interface:
			paths = append(paths, prefix)
		default:
			paths = append(paths, prefix)
		}
	}
	walk("", reflect.ValueOf(riverstream.DefaultConfig()))
	for _, p := range paths {
		switch {
		case settable[p]:
		default:
			if _, why := whyUnset(p); !why {
				t.Errorf("%s is neither set by a file nor named as unsettable: add it to the file, or to the list with why", p)
			}
		}
	}
	// A name in either list that names no field is a stale entry: a
	// settable leaf that is gone, or an unsettable name that covers
	// nothing now.
	for p := range settable {
		if !slices.Contains(paths, p) {
			t.Errorf("settable names %s, which is no field of the config", p)
		}
	}
	for p := range unsettable {
		if slices.Contains(paths, p) {
			continue
		}
		covered := false
		for _, leaf := range paths {
			if strings.HasPrefix(leaf, p+".") {
				covered = true
				break
			}
		}
		if !covered {
			t.Errorf("unsettable names %s, which is no field of the config and covers none", p)
		}
	}
}

// ptrTo returns a pointer to v.
func ptrTo[T any](v T) *T { return &v }

// Broker 0 is a broker id like any other: a file that names it gets it,
// rather than the default 1.
func TestNodeIDZero(t *testing.T) {
	l, err := Load(withFile(t, "node_id: 0\n"), env{}.lookup)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	cfg, err := l.Broker()
	if err != nil {
		t.Fatalf("Broker: %v", err)
	}
	if cfg.NodeID == nil || *cfg.NodeID != 0 {
		t.Errorf("NodeID = %v, want 0", cfg.NodeID)
	}
}
