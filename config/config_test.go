package config

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/riverpondlabs/riverstream"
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
	if cfg.Storage.URL != "sqlite:riverstream.db" || cfg.ClusterID != "" || cfg.NodeID != 1 || cfg.Admin.Addr != "" || cfg.Logger == nil {
		t.Errorf("the config is %+v", cfg)
	}
	if len(cfg.Listeners) != 1 || cfg.Listeners[0].Name != "kafka" || cfg.Listeners[0].Addr != "127.0.0.1:9092" || cfg.Listeners[0].TLS != nil || cfg.Listeners[0].Auth != nil {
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
engine:
  default_partitions: 3
  auto_create_topics: true
  max_message_bytes: 1048576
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
	if cfg.Storage.URL != "sqlite:/var/lib/riverstream/db" || cfg.ClusterID != "a-cluster" || cfg.NodeID != 7 {
		t.Errorf("the config is %+v", cfg)
	}
	if cfg.Engine.DefaultPartitions != 3 || !cfg.Engine.AutoCreateStreams || cfg.Engine.MaxMessageBytes != 1048576 {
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
	if !cfg.Logger.Enabled(context.Background(), 4) || cfg.Logger.Enabled(context.Background(), 0) {
		t.Error("the logger does not log at warn and above alone")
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
	if cfg.Logger.Enabled(context.Background(), 4) || !cfg.Logger.Enabled(context.Background(), 8) {
		t.Error("the logger does not log at error alone")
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
	// But it is nothing to a file that names its own listeners.
	named := withFile(t, "listeners:\n  - addr: 127.0.0.1:9\n")
	named.Addr = "127.0.0.1:1"
	l, _ = Load(named, vars.lookup)
	if cfg, _ := l.Broker(); cfg.Listeners[0].Addr != "127.0.0.1:9" || len(cfg.Listeners) != 1 {
		t.Errorf("the listeners are %+v", cfg.Listeners)
	}
}

func TestLoadRefuses(t *testing.T) {
	cases := map[string]string{
		"a field there is no such thing as": "nope: 1\n",
		"a value of the wrong kind":         "storage: 3\n",
		"a level that is not one":           "log:\n  level: loud\n",
		"storage of nothing":                "storage:\n  url: \"\"\n",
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
