// Package config loads a broker's configuration.
//
// A configuration comes from four places, each overriding what the one
// before it said: the defaults, a YAML file, the environment, and the
// command line. The environment and the command line say the same things in
// the same words, RIVERSTREAM_STORAGE and -storage, so that what a flag
// does is what a variable does.
//
// The storage is the one thing a file says in two ways: as a URL, or as a
// backend named by its name, with its settings under the key of its name.
// The environment and the command line say it in a URL alone, and what they
// say is the whole of it, in place of whatever the file said.
package config

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/riverpondlabs/riverstream"
	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"gopkg.in/yaml.v3"
)

// File is the configuration as a file holds it. A field left out takes its
// default, which DefaultFile names.
type File struct {
	// Storage selects the backend.
	Storage Storage `yaml:"storage"`
	// ClusterID identifies the cluster to clients. Empty has the storage
	// keep the id it made at the first start.
	ClusterID string `yaml:"cluster_id"`
	// NodeID is the broker's id in metadata. Nil is 1.
	NodeID *int32 `yaml:"node_id"`
	// Engine configures the engine.
	Engine Engine `yaml:"engine"`
	// Listeners are where clients reach the broker. None is one Kafka
	// listener on 127.0.0.1:9092, at -addr or RIVERSTREAM_ADDR where
	// either says.
	Listeners []Listener `yaml:"listeners"`
	// Kafka holds the settings of the Kafka shape: the versions a client
	// may ask in on every listener that speaks the protocol, and the
	// broker semantics Kafka names, which the engine keeps.
	Kafka Kafka `yaml:"kafka"`
	// Admin is the operations endpoint.
	Admin Admin `yaml:"admin"`
	// Log says what is logged.
	Log Log `yaml:"log"`
}

// Kafka holds the settings a Kafka operator would look for together: the
// versions a client may ask in, and the broker semantics Kafka itself names,
// which the engine keeps whatever protocol speaks to it.
type Kafka struct {
	// MinProduceVersion is the oldest Produce version the broker answers.
	// The versions before 3 carry the message sets the log kept before
	// record batches, which a producer of them has turned into batches.
	// Zero, the oldest, is what a broker answers every client with; a
	// deployment whose clients are all newer than that may raise it, to
	// what Kafka 3.9 answers at the least (3).
	MinProduceVersion int16 `yaml:"min_produce_version"`
	// MinFetchVersion is the oldest Fetch version the broker answers.
	// The versions before 4 are answered with the message sets a consumer
	// of them reads, written back from the batches the log keeps. Zero,
	// the oldest, is what a broker answers every client with; a deployment
	// whose clients are all newer may raise it, to what Kafka 3.9 answers
	// at the least (4).
	MinFetchVersion int16 `yaml:"min_fetch_version"`
	// DefaultPartitions is how many partitions a topic made without a
	// number of its own has.
	DefaultPartitions *int32 `yaml:"default_partitions"`
	// AutoCreateTopics has a topic nobody made made when a client asks
	// for it and allows it.
	AutoCreateTopics *bool `yaml:"auto_create_topics"`
	// AutoCreateOnProduce has a topic nobody made made by the produce
	// that names it, with the default partitions. Kafka's broker refuses
	// such a produce, so this is riverstream's own behaviour.
	AutoCreateOnProduce *bool `yaml:"auto_create_on_produce"`
	// MaxMessageBytes is the largest batch of records a topic takes.
	MaxMessageBytes *int `yaml:"max_message_bytes"`
	// Retention is how long records are kept on a topic that sets no
	// retention of its own, as a Go duration such as "168h". A negative
	// one, such as "-1s", keeps them for good.
	Retention *time.Duration `yaml:"retention"`
	// TimestampType says who timestamps records on a topic that sets no
	// type of its own: CreateTime, the producer's time, or LogAppendTime,
	// the broker's, as Kafka's log.message.timestamp.type does. Empty is
	// CreateTime, which is Kafka's default.
	TimestampType string `yaml:"timestamp_type"`
	// MaxTimestampSkew is how far ahead of the broker's clock a record may
	// be stamped on a topic that sets no limit of its own, as Kafka's
	// log.message.timestamp.after.max.ms does, as a Go duration such as
	// "1h". A negative one, such as "-1s", is no limit, which is the
	// default. Zero takes the default as well, so 0s is no limit and not a
	// limit of zero: a topic that takes no record stamped ahead of the
	// clock sets its own message.timestamp.after.max.ms to 0.
	MaxTimestampSkew *time.Duration `yaml:"max_timestamp_skew"`
	// MaxTimestampLag is how far behind the broker's clock a record may be
	// stamped on such a topic, as Kafka's log.message.timestamp.before.max.ms
	// does. A negative one is no limit, which is the default, and zero
	// takes the default too, as it does for MaxTimestampSkew.
	MaxTimestampLag *time.Duration `yaml:"max_timestamp_lag"`
}

// Storage selects the storage backend, and says how it is opened.
type Storage struct {
	// URL names the backend by its scheme: "sqlite:data/riverstream.db"
	// keeps a file, "pebble:data/riverstream" a directory, and "memory://"
	// keeps everything in memory. The options a backend takes are its
	// query, as "sqlite:data/db?synchronous=full". A URL is not written
	// beside a backend.
	URL string `yaml:"url"`
	// Backend names the backend by its name: sqlite, pebble or memory. Its
	// settings are then read from under the key of its name, rather than
	// from a URL's query.
	Backend string `yaml:"backend"`
	// SQLite is how the SQLite backend is opened, when it is the backend.
	SQLite SQLite `yaml:"sqlite"`
	// Pebble is how the Pebble backend is opened, when it is the backend.
	Pebble Pebble `yaml:"pebble"`
}

// SQLite is how the SQLite backend is opened. A field left out is the
// backend's own default.
type SQLite struct {
	// Path is the database file, relative to the working directory or
	// absolute. ":memory:" is a database that lives only in the process.
	Path string `yaml:"path"`
	// BusyTimeout is how long a write waits for another process's lock, as
	// a Go duration such as "5s". Nil is 5s.
	BusyTimeout *time.Duration `yaml:"busy_timeout"`
	// Synchronous is how surely a commit survives: off, normal or full.
	// Empty is normal.
	Synchronous string `yaml:"synchronous"`
	// MaxOpenConns is how many connections serve one database's reads at
	// once. Nil is 8.
	MaxOpenConns *int `yaml:"max_open_conns"`
	// MaxOpenStreams is how many streams' log files are open at once. Nil
	// is 128.
	MaxOpenStreams *int `yaml:"max_open_streams"`
	// StreamIdleTimeout is how long a stream's log file stays open without
	// being used, as a Go duration such as "5m". Nil is 5m. Zero keeps
	// every stream's file open.
	StreamIdleTimeout *time.Duration `yaml:"stream_idle_timeout"`
}

// Pebble is how the Pebble backend is opened. A field left out is the
// backend's own default.
type Pebble struct {
	// Dir is the directory the store is kept in, relative to the working
	// directory or absolute.
	Dir string `yaml:"dir"`
	// Sync flushes every commit to the disk before it returns, where a
	// commit is otherwise left to the operating system.
	Sync bool `yaml:"sync"`
	// Cache is the room the block cache may take, as 64MiB or a number of
	// bytes. Empty is 8MiB.
	Cache Size `yaml:"cache"`
	// MemTable is the room a memory table takes before it is written out,
	// as 16MiB or a number of bytes. Empty is 4MiB.
	MemTable Size `yaml:"memtable"`
}

// Size is a number of bytes as a file writes it: a number, or a number with
// a unit, as 64MiB.
type Size string

// UnmarshalYAML reads a size from a number or a string.
func (s *Size) UnmarshalYAML(node *yaml.Node) error {
	switch node.Tag {
	case "!!int", "!!str":
		*s = Size(node.Value)
		return nil
	}
	return fmt.Errorf("a size is a number of bytes, or a number with a unit such as 64MiB, not %s", node.ShortTag())
}

// storageURL is the URL that opens the storage, whichever way it was
// described. The broker opens its storage by URL, so a backend named by its
// name is said as one. It fails for a storage that is not one: that names
// both a URL and a backend, or neither, or a backend there is not, or one
// without where it is kept.
func (s Storage) storageURL() (string, error) {
	switch {
	case s.URL != "" && s.Backend != "":
		return "", errors.New("config: the storage names both a URL and a backend, and its settings are the one's or the other's")
	case s.URL != "":
		return s.URL, nil
	case s.Backend == "":
		return "", errors.New("config: the storage names neither a URL nor a backend")
	case s.Backend == "sqlite":
		return s.SQLite.storageURL()
	case s.Backend == "pebble":
		return s.Pebble.storageURL()
	case s.Backend == "memory":
		return "memory://", nil
	}
	return "", fmt.Errorf("config: the storage backend %q is not one of sqlite, pebble and memory", s.Backend)
}

// storageURL is the URL that opens the SQLite backend as described.
func (s SQLite) storageURL() (string, error) {
	if s.Path == "" {
		return "", errors.New("config: the sqlite backend is named without a sqlite.path")
	}
	options := url.Values{}
	if s.BusyTimeout != nil {
		options.Set("busy_timeout", s.BusyTimeout.String())
	}
	if s.Synchronous != "" {
		options.Set("synchronous", s.Synchronous)
	}
	if s.MaxOpenConns != nil {
		options.Set("max_open_conns", strconv.Itoa(*s.MaxOpenConns))
	}
	if s.MaxOpenStreams != nil {
		options.Set("max_open_streams", strconv.Itoa(*s.MaxOpenStreams))
	}
	if s.StreamIdleTimeout != nil {
		options.Set("stream_idle_timeout", s.StreamIdleTimeout.String())
	}
	return backendURL("sqlite", s.Path, options), nil
}

// storageURL is the URL that opens the Pebble backend as described.
func (p Pebble) storageURL() (string, error) {
	if p.Dir == "" {
		return "", errors.New("config: the pebble backend is named without a pebble.dir")
	}
	options := url.Values{}
	if p.Sync {
		options.Set("sync", "true")
	}
	if p.Cache != "" {
		options.Set("cache", string(p.Cache))
	}
	if p.MemTable != "" {
		options.Set("memtable", string(p.MemTable))
	}
	return backendURL("pebble", p.Dir, options), nil
}

// backendURL is the URL of a backend kept at where, with the options in its
// query. Where is written as it is: the path is taken to be a path, and the
// options are escaped as a query is.
func backendURL(scheme, where string, options url.Values) string {
	u := scheme + ":" + where
	if len(options) > 0 {
		u += "?" + options.Encode()
	}
	return u
}

// Engine configures the engine. A field left nil is the engine's default.
// The settings a Kafka operator would name live in Kafka: they say what the
// broker does with topics and records, which every protocol speaks.
type Engine struct {
	// VacuumInterval is how often the storage is looked at for a vacuum
	// of its idle moments, as a Go duration such as "1m". The storage
	// answers the look only when it can be vacuumed.
	VacuumInterval *time.Duration `yaml:"vacuum_interval"`
	// VacuumIdle is how long without a produce the broker must have been
	// when a vacuum runs, as a Go duration such as "1m". A negative one,
	// such as "-1s", never finds the broker idle, which turns the
	// automatic vacuum off.
	VacuumIdle *time.Duration `yaml:"vacuum_idle"`
	// VacuumMinReclaim is how many bytes of reclaimable room the storage
	// must hold before a vacuum is worth its rewrite.
	VacuumMinReclaim *int64 `yaml:"vacuum_min_reclaim"`
	// Coordinator configures the consumer group coordinator. A field left
	// nil is the coordinator's default.
	Coordinator Coordinator `yaml:"coordinator"`
}

// Coordinator configures the consumer group coordinator.
type Coordinator struct {
	// EmptyGroupTTL is how long a group with no member and no committed
	// position is kept before it is forgotten, as a Go duration such as
	// "168h" or "30m". A negative one, such as "-1s", keeps every empty
	// group.
	EmptyGroupTTL *time.Duration `yaml:"empty_group_ttl"`
	// MaxRebalanceTimeout bounds how long a rebalance may take, however
	// long a member asks for.
	MaxRebalanceTimeout *time.Duration `yaml:"max_rebalance_timeout"`
}

// Listener is where clients reach the broker.
type Listener struct {
	// Name names the listener. Empty is the protocol's name.
	Name string `yaml:"name"`
	// Protocol is what the listener speaks. Empty is kafka, the one
	// there is.
	Protocol string `yaml:"protocol"`
	// Addr is the "host:port" bound, with ":0" for any free port.
	Addr string `yaml:"addr"`
	// Advertised is the "host:port" clients are told of, for a broker
	// reached at another address than it binds.
	Advertised string `yaml:"advertised"`
	// TLS has the listener served over TLS.
	TLS *TLS `yaml:"tls"`
	// Auth has the listener insist on authentication.
	Auth *Auth `yaml:"auth"`
	// AdminPrincipals are the authenticated users allowed to administer
	// the broker over the protocol, such as managing SCRAM credentials.
	// With authentication on and none named, no client may.
	AdminPrincipals []string `yaml:"admin_principals"`
	// MaxConnections is how many connections may be open at once. None
	// named is riverstream.DefaultMaxConnections; zero is no limit.
	MaxConnections *int `yaml:"max_connections"`
}

// TLS has a listener served over TLS.
type TLS struct {
	// Cert and Key are the certificate chain and the private key, each a
	// PEM file.
	Cert string `yaml:"cert"`
	Key  string `yaml:"key"`
}

// Auth has a listener insist on authentication.
type Auth struct {
	// Mechanisms are the SASL mechanisms offered: PLAIN, SCRAM-SHA-256
	// and SCRAM-SHA-512. None is every one.
	Mechanisms []string `yaml:"mechanisms"`
}

// Admin is the operations endpoint.
type Admin struct {
	// Addr is the "host:port" bound. Empty has no endpoint.
	Addr string `yaml:"addr"`
	// Token is required of every request when set, as a bearer token or
	// X-Admin-Token. Empty leaves the endpoint open.
	Token string `yaml:"token"`
}

// Log says what is logged.
type Log struct {
	// Level is debug, info, warn or error. Empty is info.
	Level string `yaml:"level"`
}

// DefaultFile is the configuration with nothing set: what a broker runs
// with when no file, variable or flag says otherwise.
func DefaultFile() File {
	return File{Storage: Storage{URL: "sqlite:riverstream.db"}}
}

// Flags are what the command line says. Each is a flag's value, which the
// environment's variable gives when the flag is absent.
type Flags struct {
	// Config is the file to read: -config, RIVERSTREAM_CONFIG. Empty has
	// riverstream.yaml read when it is there.
	Config string
	// Storage is -storage, RIVERSTREAM_STORAGE.
	Storage string
	// Addr is -addr, RIVERSTREAM_ADDR: where the Kafka listener binds,
	// when the file names no listener.
	Addr string
	// AdminAddr is -admin-addr, RIVERSTREAM_ADMIN_ADDR.
	AdminAddr string
	// AdminToken is -admin-token, RIVERSTREAM_ADMIN_TOKEN.
	AdminToken string
	// ClusterID is -cluster-id, RIVERSTREAM_CLUSTER_ID.
	ClusterID string
	// LogLevel is -log-level, RIVERSTREAM_LOG_LEVEL.
	LogLevel string
}

// The environment variables that say what the flags do.
const (
	EnvConfig     = "RIVERSTREAM_CONFIG"
	EnvStorage    = "RIVERSTREAM_STORAGE"
	EnvAddr       = "RIVERSTREAM_ADDR"
	EnvAdminAddr  = "RIVERSTREAM_ADMIN_ADDR"
	EnvAdminToken = "RIVERSTREAM_ADMIN_TOKEN"
	EnvClusterID  = "RIVERSTREAM_CLUSTER_ID"
	EnvLogLevel   = "RIVERSTREAM_LOG_LEVEL"
)

// DefaultPath is the file read when none is named, when it is there.
const DefaultPath = "riverstream.yaml"

// Loaded is a configuration as it was worked out.
type Loaded struct {
	// File is the configuration, with every override applied.
	File File
	// Source is the file it was read from, and "" when none was.
	Source string
	// Overridden names what the command line and the environment set,
	// in the order they were applied: "-addr" or "RIVERSTREAM_ADDR".
	Overridden []string
}

// Load works out the configuration from the file, the environment and the
// command line, in that order. getenv is os.LookupEnv, or anything else in
// a test. It fails for a file that cannot be read or parsed, and for a
// field the file names that no configuration has.
func Load(flags Flags, getenv func(string) (string, bool)) (*Loaded, error) {
	l := &Loaded{File: DefaultFile()}
	if path, _ := pick(flags.Config, EnvConfig, getenv); path != "" {
		if err := l.readFile(path); err != nil {
			return nil, err
		}
	} else if _, err := os.Stat(DefaultPath); err == nil {
		if err := l.readFile(DefaultPath); err != nil {
			return nil, err
		}
	}

	// What the command line and the environment say: the command line
	// first, as it is the hand that is on the broker now.
	for _, o := range []struct {
		flag, env string
		apply     func(*File, string)
	}{
		{flags.Storage, EnvStorage, func(f *File, v string) {
			// A URL from the command line or the environment names the
			// backend in full, in place of whatever the file said, a
			// backend by its name included.
			f.Storage.URL = v
			f.Storage.Backend = ""
		}},
		{flags.Addr, EnvAddr, func(f *File, v string) {
			// The address is of the first listener, which is made
			// when the file names none: a command line address is
			// the last word like every other override.
			if len(f.Listeners) == 0 {
				f.Listeners = defaultListeners(v)
			} else {
				f.Listeners[0].Addr = v
			}
		}},
		{flags.AdminAddr, EnvAdminAddr, func(f *File, v string) { f.Admin.Addr = v }},
		{flags.AdminToken, EnvAdminToken, func(f *File, v string) { f.Admin.Token = v }},
		{flags.ClusterID, EnvClusterID, func(f *File, v string) { f.ClusterID = v }},
		{flags.LogLevel, EnvLogLevel, func(f *File, v string) { f.Log.Level = v }},
	} {
		if value, source := pick(o.flag, o.env, getenv); value != "" {
			o.apply(&l.File, value)
			l.Overridden = append(l.Overridden, source)
		}
	}
	if len(l.File.Listeners) == 0 {
		l.File.Listeners = defaultListeners("")
	}
	if _, err := l.File.Storage.storageURL(); err != nil {
		return nil, err
	}
	return l, nil
}

// readFile reads the file into the configuration.
func (l *Loaded) readFile(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("config: reading %s: %w", path, err)
	}
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true)
	if err := dec.Decode(&l.File); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("config: parsing %s: %w", path, err)
	}
	// The defaults name a URL. A file that names a backend by its name
	// means it in place of that URL: the two are not written together. A
	// URL the file gives that is the default's is the default still.
	if l.File.Storage.Backend != "" && l.File.Storage.URL == DefaultFile().Storage.URL {
		l.File.Storage.URL = ""
	}
	l.Source = path
	return nil
}

// pick is what the command line says, or the environment when the command
// line is silent, and where it came from: "-addr" or "RIVERSTREAM_ADDR".
func pick(flag, env string, getenv func(string) (string, bool)) (string, string) {
	if flag != "" {
		return flag, "-" + strings.ToLower(strings.NewReplacer("_", "-").Replace(strings.TrimPrefix(env, "RIVERSTREAM_")))
	}
	if value, ok := getenv(env); ok && value != "" {
		return value, env
	}
	return "", ""
}

// defaultListeners is the one listener a configuration names when none is
// named, at the address, or the loopback's.
func defaultListeners(addr string) []Listener {
	if addr == "" {
		addr = "127.0.0.1:9092"
	}
	limit := riverstream.DefaultMaxConnections
	return []Listener{{Name: kafka.Name, Protocol: kafka.Name, Addr: addr, MaxConnections: &limit}}
}

// StorageURL is the URL that opens the storage the configuration names,
// whichever way the file described it. It fails as Broker does for a storage
// that is not one. A command that goes to the storage rather than to the
// broker, as the user commands do, asks for it.
func (l *Loaded) StorageURL() (string, error) {
	return l.File.Storage.storageURL()
}

// Broker is the broker's configuration: what the file, the environment and
// the command line worked out to. It fails for a value that is no value,
// such as a log level that is not one.
func (l *Loaded) Broker() (riverstream.Config, error) {
	f := l.File
	cfg := riverstream.DefaultConfig()
	storage, err := f.Storage.storageURL()
	if err != nil {
		return cfg, err
	}
	cfg.Storage.URL = storage
	cfg.ClusterID = f.ClusterID
	if f.NodeID != nil {
		cfg.NodeID = f.NodeID
	}
	if f.Engine.VacuumInterval != nil {
		cfg.Engine.VacuumInterval = *f.Engine.VacuumInterval
	}
	if f.Engine.VacuumIdle != nil {
		cfg.Engine.VacuumIdle = *f.Engine.VacuumIdle
	}
	if f.Engine.VacuumMinReclaim != nil {
		cfg.Engine.VacuumMinReclaim = *f.Engine.VacuumMinReclaim
	}
	if f.Engine.Coordinator.EmptyGroupTTL != nil {
		cfg.Engine.Coordinator.EmptyGroupTTL = *f.Engine.Coordinator.EmptyGroupTTL
	}
	if f.Engine.Coordinator.MaxRebalanceTimeout != nil {
		cfg.Engine.Coordinator.MaxRebalanceTimeout = *f.Engine.Coordinator.MaxRebalanceTimeout
	}
	cfg.Kafka.MinProduceVersion = f.Kafka.MinProduceVersion
	cfg.Kafka.MinFetchVersion = f.Kafka.MinFetchVersion
	if f.Kafka.DefaultPartitions != nil {
		cfg.Engine.DefaultPartitions = *f.Kafka.DefaultPartitions
	}
	if f.Kafka.AutoCreateTopics != nil {
		cfg.Engine.AutoCreateStreams = *f.Kafka.AutoCreateTopics
	}
	if f.Kafka.AutoCreateOnProduce != nil {
		cfg.Engine.AutoCreateStreamsOnProduce = *f.Kafka.AutoCreateOnProduce
	}
	if f.Kafka.MaxMessageBytes != nil {
		cfg.Engine.MaxMessageBytes = *f.Kafka.MaxMessageBytes
	}
	if f.Kafka.Retention != nil {
		cfg.Engine.Retention = *f.Kafka.Retention
	}
	if f.Kafka.MaxTimestampSkew != nil {
		cfg.Engine.MaxTimestampSkew = *f.Kafka.MaxTimestampSkew
	}
	if f.Kafka.MaxTimestampLag != nil {
		cfg.Engine.MaxTimestampLag = *f.Kafka.MaxTimestampLag
	}
	if f.Kafka.TimestampType != "" {
		kind, known := engine.TimestampTypeNamed(f.Kafka.TimestampType)
		if !known {
			return cfg, fmt.Errorf("config: the timestamp type %q, and it must be CreateTime or LogAppendTime", f.Kafka.TimestampType)
		}
		cfg.Engine.TimestampType = kind
	}
	cfg.Listeners = nil
	for _, in := range f.Listeners {
		out := riverstream.Listener{
			Name:            in.Name,
			Protocol:        in.Protocol,
			Addr:            in.Addr,
			Advertised:      in.Advertised,
			AdminPrincipals: in.AdminPrincipals,
			// A limit the file leaves out is the default one, where a
			// zero written there is no limit at all.
			MaxConnections: riverstream.DefaultMaxConnections,
		}
		if in.MaxConnections != nil {
			out.MaxConnections = *in.MaxConnections
		}
		if in.TLS != nil {
			out.TLS = &riverstream.TLSConfig{CertFile: in.TLS.Cert, KeyFile: in.TLS.Key}
		}
		if in.Auth != nil {
			out.Auth = &auth.Config{Mechanisms: in.Auth.Mechanisms}
		}
		cfg.Listeners = append(cfg.Listeners, out)
	}
	cfg.Admin.Addr = f.Admin.Addr
	cfg.Admin.Token = f.Admin.Token
	if _, err := l.Level(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Level is the level the configuration asks to log at. It fails for a level
// that is not one.
func (l *Loaded) Level() (slog.Level, error) {
	level := slog.LevelInfo
	if l.File.Log.Level != "" {
		if err := level.UnmarshalText([]byte(l.File.Log.Level)); err != nil {
			return 0, fmt.Errorf("config: the log level %q: %w", l.File.Log.Level, err)
		}
	}
	return level, nil
}
