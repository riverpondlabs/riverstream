// Package engine implements the streaming semantics of the broker on top of
// a storage backend.
//
// The engine is what a protocol adapter calls. It knows what a stream is,
// what may be appended to one, how a reader waits for records, and how long
// records are kept. It knows nothing of a wire protocol, and nothing of how
// a backend stores anything: it sees the backend through package store, and
// fails with the codes of package errors, which an adapter maps onto its own
// protocol's errors.
//
// The engine keeps no state of its own that a restart loses. Everything a
// request needs is read from the backend, apart from three things that are
// only useful in the process: the settings of streams that were asked for,
// the notes that wake a waiting reader when a stream gets records, and where
// compaction last left each compacted partition.
package engine

import (
	stderrors "errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/riverpondlabs/riverstream/engine/coordinator"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
)

// The configuration entries a stream can have that the engine reads. Any
// other entry is stored and handed back as it is.
const (
	// ConfigCleanupPolicy says what happens to old records: "delete",
	// "compact", or both, as a comma-separated list.
	ConfigCleanupPolicy = "cleanup.policy"
	// ConfigRetentionMS is how long records are kept, in milliseconds.
	// -1 keeps them for good.
	ConfigRetentionMS = "retention.ms"
	// ConfigRetentionBytes is how many bytes of records a partition
	// keeps. -1 keeps them for good.
	ConfigRetentionBytes = "retention.bytes"
	// ConfigMaxMessageBytes is the largest batch the stream takes, in
	// bytes.
	ConfigMaxMessageBytes = "max.message.bytes"
	// ConfigTimestampType says who timestamps records: "CreateTime" for
	// the producer, "LogAppendTime" for the log.
	ConfigTimestampType = "message.timestamp.type"
)

// Config is how an engine is set up. A zero field takes its default.
type Config struct {
	// DefaultPartitions is how many partitions a stream gets when it is
	// created without a number. The default is 1.
	DefaultPartitions int32
	// AutoCreateStreams says whether asking for a stream that does not
	// exist creates it. The default is false.
	AutoCreateStreams bool
	// AutoCreateStreamsOnProduce says whether producing to a stream that
	// does not exist creates it, with the engine's default partitions.
	// Kafka's broker refuses such a produce, so this is a setting of the
	// engine's own rather than one of Kafka's, and the default is false.
	// It asks nothing of AutoCreateStreams: each governs its own path.
	AutoCreateStreamsOnProduce bool
	// MaxMessageBytes is the largest batch a stream takes when the stream
	// does not set its own limit. The default is 1048588, which is
	// Kafka's.
	MaxMessageBytes int
	// Retention is how long records are kept on a stream that does not set
	// its own retention, as log.retention.ms sets it in Kafka. A negative
	// one, such as -1s, keeps them for good. The default is 7 days, which
	// is Kafka's.
	Retention time.Duration
	// MaxTimestampSkew is how far ahead of the engine's clock a record's
	// timestamp may be. A record with a later one is refused. The default
	// is an hour.
	MaxTimestampSkew time.Duration
	// MaxDecodedBytes bounds what decoding the records of one batch may
	// allocate, which a small compressed batch could otherwise exhaust.
	// The default is that of the record package.
	MaxDecodedBytes int
	// MaintenanceInterval is how often records that have outlived their
	// stream's retention are removed, and compacted streams are
	// compacted. The default is 10 minutes.
	MaintenanceInterval time.Duration
	// VacuumInterval is how often the engine looks whether the storage is
	// idle enough and holds enough reclaimable room to be vacuumed, when
	// the storage can be vacuumed at all. The default is a minute.
	VacuumInterval time.Duration
	// VacuumIdle is how long without an append the broker must have been
	// when a vacuum runs, so that one never holds the writer up under
	// traffic. A negative one, such as -1s, never finds the broker idle,
	// which turns the automatic vacuum off. The default is a minute.
	VacuumIdle time.Duration
	// VacuumMinReclaim is how much reclaimable room the storage must hold
	// before a vacuum is worth its rewrite. The default is 64 MiB.
	VacuumMinReclaim int64
	// MaxFetchWait is how long a read may wait for records, however long
	// it asks to. The default is 5 minutes.
	MaxFetchWait time.Duration
	// MaxFetchBytes is the largest encoded size a read returns, however
	// much it asks for. The default is 57671680, which is Kafka's.
	MaxFetchBytes int
	// Logger is where the engine logs. The default is slog.Default.
	Logger *slog.Logger
	// Coordinator is how the consumer group coordinator is set up. Its
	// zero fields take its defaults.
	Coordinator coordinator.Config
}

// Kafka's defaults, which are the engine's.
const (
	kafkaDefaultMaxMessageBytes = 1048588 // a mebibyte and the batch header
	kafkaDefaultMaxFetchBytes   = 57671680
	kafkaDefaultRetention       = 7 * 24 * time.Hour
)

// The engine's own defaults.
const (
	defaultPartitions        = int32(1)
	defaultMaxTimestampSkew  = time.Hour
	defaultMaintenancePeriod = 10 * time.Minute
	defaultVacuumInterval    = time.Minute
	defaultVacuumIdle        = time.Minute
	defaultVacuumMinReclaim  = 64 << 20
	defaultMaxFetchWait      = 5 * time.Minute
)

// DefaultConfig returns the config an engine gets when every field is zero.
func DefaultConfig() Config {
	return Config{
		DefaultPartitions:   defaultPartitions,
		MaxMessageBytes:     kafkaDefaultMaxMessageBytes,
		Retention:           kafkaDefaultRetention,
		MaxTimestampSkew:    defaultMaxTimestampSkew,
		MaxDecodedBytes:     record.DefaultMaxDecodedBytes,
		MaintenanceInterval: defaultMaintenancePeriod,
		VacuumInterval:      defaultVacuumInterval,
		VacuumIdle:          defaultVacuumIdle,
		VacuumMinReclaim:    defaultVacuumMinReclaim,
		MaxFetchWait:        defaultMaxFetchWait,
		MaxFetchBytes:       kafkaDefaultMaxFetchBytes,
	}
}

// withDefaults returns the config with every zero field set to its default.
func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.DefaultPartitions == 0 {
		c.DefaultPartitions = d.DefaultPartitions
	}
	if c.MaxMessageBytes == 0 {
		c.MaxMessageBytes = d.MaxMessageBytes
	}
	if c.Retention == 0 {
		c.Retention = d.Retention
	}
	if c.MaxTimestampSkew == 0 {
		c.MaxTimestampSkew = d.MaxTimestampSkew
	}
	if c.MaxDecodedBytes == 0 {
		c.MaxDecodedBytes = d.MaxDecodedBytes
	}
	if c.MaintenanceInterval == 0 {
		c.MaintenanceInterval = d.MaintenanceInterval
	}
	if c.VacuumInterval == 0 {
		c.VacuumInterval = d.VacuumInterval
	}
	if c.VacuumIdle == 0 {
		c.VacuumIdle = d.VacuumIdle
	}
	if c.VacuumMinReclaim == 0 {
		c.VacuumMinReclaim = d.VacuumMinReclaim
	}
	if c.MaxFetchWait == 0 {
		c.MaxFetchWait = d.MaxFetchWait
	}
	if c.MaxFetchBytes == 0 {
		c.MaxFetchBytes = d.MaxFetchBytes
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// Validate reports what is wrong with the config, if anything.
func (c Config) Validate() error {
	switch {
	case c.DefaultPartitions < 0:
		return stderrors.New("engine: DefaultPartitions is negative")
	case c.MaxMessageBytes < 0:
		return stderrors.New("engine: MaxMessageBytes is negative")
	case c.MaxTimestampSkew < 0:
		return stderrors.New("engine: MaxTimestampSkew is negative")
	case c.MaxDecodedBytes < 0:
		return stderrors.New("engine: MaxDecodedBytes is negative")
	case c.MaintenanceInterval < 0:
		return stderrors.New("engine: MaintenanceInterval is negative")
	case c.VacuumInterval < 0:
		return stderrors.New("engine: VacuumInterval is negative")
	case c.VacuumMinReclaim < 0:
		return stderrors.New("engine: VacuumMinReclaim is negative")
	case c.MaxFetchWait < 0:
		return stderrors.New("engine: MaxFetchWait is negative")
	case c.MaxFetchBytes < 0:
		return stderrors.New("engine: MaxFetchBytes is negative")
	}
	return c.Coordinator.Validate()
}

// settings are a stream's configuration as the engine reads them.
type streamSettings struct {
	// delete says whether records are removed once they have outlived
	// their retention, and compact whether like keys are merged.
	delete          bool
	compact         bool
	retention       time.Duration // negative keeps records for good
	retentionBytes  int64         // negative keeps records for good
	maxMessageBytes int
	timestampType   record.TimestampType
}

// parseSettings reads a stream's configuration, over the engine's defaults.
// It fails with errors.InvalidConfig for an entry the engine reads and cannot
// make sense of.
func (e *Engine) parseSettings(config map[string]string) (streamSettings, error) {
	s := streamSettings{
		delete:          true,
		retention:       e.cfg.Retention,
		retentionBytes:  -1,
		maxMessageBytes: e.cfg.MaxMessageBytes,
		timestampType:   record.CreateTime,
	}
	if raw, ok := config[ConfigCleanupPolicy]; ok {
		var removes, merges bool
		for _, policy := range splitList(raw) {
			switch policy {
			case "delete":
				removes = true
			case "compact":
				merges = true
			default:
				return streamSettings{}, errors.New(errors.InvalidConfig, "%s = %q, which has a policy that is neither delete nor compact", ConfigCleanupPolicy, raw)
			}
		}
		s.delete, s.compact = removes, merges
	}
	if raw, ok := config[ConfigRetentionMS]; ok {
		ms, err := parseInt64(ConfigRetentionMS, raw)
		if err != nil {
			return streamSettings{}, err
		}
		if ms < -1 {
			return streamSettings{}, errors.New(errors.InvalidConfig, "%s = %d, and must be at least -1", ConfigRetentionMS, ms)
		}
		s.retention = time.Duration(ms) * time.Millisecond
	}
	if raw, ok := config[ConfigRetentionBytes]; ok {
		bytes, err := parseInt64(ConfigRetentionBytes, raw)
		if err != nil {
			return streamSettings{}, err
		}
		if bytes < -1 {
			return streamSettings{}, errors.New(errors.InvalidConfig, "%s = %d, and must be at least -1", ConfigRetentionBytes, bytes)
		}
		s.retentionBytes = bytes
	}
	if raw, ok := config[ConfigMaxMessageBytes]; ok {
		bytes, err := parseInt64(ConfigMaxMessageBytes, raw)
		if err != nil {
			return streamSettings{}, err
		}
		if bytes < 0 {
			return streamSettings{}, errors.New(errors.InvalidConfig, "%s = %d, and must not be negative", ConfigMaxMessageBytes, bytes)
		}
		s.maxMessageBytes = int(bytes)
	}
	if raw, ok := config[ConfigTimestampType]; ok {
		switch raw {
		case "CreateTime":
			s.timestampType = record.CreateTime
		case "LogAppendTime":
			s.timestampType = record.LogAppendTime
		default:
			return streamSettings{}, errors.New(errors.InvalidConfig, "%s = %q, and must be CreateTime or LogAppendTime", ConfigTimestampType, raw)
		}
	}
	return s, nil
}

// parseInt64 reads an integer configuration entry, and fails with
// errors.InvalidConfig when it is not one.
func parseInt64(name, raw string) (int64, error) {
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, errors.Wrapf(err, errors.InvalidConfig, "%s = %q, which is not an integer", name, raw)
	}
	return n, nil
}

// splitList splits a comma-separated list, dropping empty items.
func splitList(raw string) []string {
	var items []string
	for _, item := range strings.Split(raw, ",") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	return items
}
