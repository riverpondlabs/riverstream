package kafka

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/engine"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// createTopics makes the streams a client asks for.
func (s *Server) createTopics(r *request, q *kmsg.CreateTopicsRequest) (*kmsg.CreateTopicsResponse, error) {
	resp := kmsg.NewCreateTopicsResponse()
	seen := make(map[string]bool, len(q.Topics))
	for _, t := range q.Topics {
		out := defaults(&kmsg.CreateTopicsResponseTopic{Topic: t.Topic})
		switch {
		case seen[t.Topic]:
			failTopic(out, errInvalidRequest, fmt.Sprintf("the request names the topic %q more than once", t.Topic))
		default:
			seen[t.Topic] = true
			spec, code, why := s.creatable(t)
			switch {
			case code != errNone:
				failTopic(out, code, why)
			case q.ValidateOnly:
				// The request asks only whether the topic could be
				// made.
			default:
				stream, err := s.engine.CreateStream(r.ctx, spec)
				if err != nil {
					failTopic(out, codeOf(err), err.Error())
				} else {
					out.TopicID = [16]byte(stream.ID)
					out.NumPartitions = stream.Partitions
					out.ReplicationFactor = 1
				}
			}
		}
		resp.Topics = append(resp.Topics, *out)
	}
	return &resp, nil
}

// failTopic sets a created topic's error in the answer, on the topic and on
// its config alike, with what is wrong with it.
func failTopic(t *kmsg.CreateTopicsResponseTopic, code errorCode, why string) {
	t.ErrorCode, t.ConfigErrorCode, t.ErrorMessage = int16(code), int16(code), &why
}

// creatable judges a topic a client wants made the way Kafka does, and
// returns the stream to make of it, or the error and what is wrong with it.
// The cluster has one node, which is the only replica a partition can have.
func (s *Server) creatable(t kmsg.CreateTopicsRequestTopic) (engine.CreateStreamRequest, errorCode, string) {
	var none engine.CreateStreamRequest
	if err := engine.ValidateStreamName(t.Topic); err != nil {
		return none, errInvalidTopic, err.Error()
	}
	// The partitions may be given a number, or laid out replica by
	// replica. They may not be given both.
	if len(t.ReplicaAssignment) > 0 && t.NumPartitions != -1 {
		return none, errInvalidRequest, fmt.Sprintf("both the number of partitions and the replica assignment are set for topic %q", t.Topic)
	}
	partitions := t.NumPartitions
	if len(t.ReplicaAssignment) > 0 {
		// Every partition is laid out, on brokers there are, numbered
		// from 0 with none left out.
		for i, a := range t.ReplicaAssignment {
			if a.Partition != int32(i) {
				return none, errInvalidReplicaAssignment, fmt.Sprintf("the replica assignment of topic %q names partition %d where it should name %d", t.Topic, a.Partition, i)
			}
			for _, broker := range a.Replicas {
				if broker != s.cfg.NodeID {
					return none, errInvalidReplicaAssignment, fmt.Sprintf("the replica assignment of topic %q names broker %d, which is not in the cluster", t.Topic, broker)
				}
			}
		}
		partitions = int32(len(t.ReplicaAssignment))
	}
	switch {
	case partitions == -1:
		partitions = s.engine.DefaultPartitions()
	case partitions <= 0:
		return none, errInvalidPartitions, fmt.Sprintf("the number of partitions of topic %q is %d, and must be at least 1", t.Topic, partitions)
	}
	// A partition can be replicated once, which is the default.
	if t.ReplicationFactor != -1 && t.ReplicationFactor != 1 {
		return none, errInvalidReplicationFactor, fmt.Sprintf("a partition of topic %q cannot be replicated %d times: the cluster has one broker", t.Topic, t.ReplicationFactor)
	}
	config := make(map[string]string, len(t.Configs))
	for _, c := range t.Configs {
		// A null value names a config the topic wants left at its
		// default.
		config[c.Name] = ""
		if c.Value != nil {
			config[c.Name] = *c.Value
		}
	}
	// Every entry the engine reads has to make sense to it.
	if err := s.engine.ValidateStreamConfig(config); err != nil {
		return none, errInvalidConfig, err.Error()
	}
	return engine.CreateStreamRequest{Name: t.Topic, Partitions: partitions, Config: config}, errNone, ""
}

// deleteTopics removes the streams a client asks for.
func (s *Server) deleteTopics(r *request, q *kmsg.DeleteTopicsRequest) (*kmsg.DeleteTopicsResponse, error) {
	resp := kmsg.NewDeleteTopicsResponse()
	// Up to version 5 a request names topics by name. From version 6 it
	// names them by name, or by id.
	wanted := make([]kmsg.DeleteTopicsRequestTopic, 0, len(q.TopicNames)+len(q.Topics))
	for _, name := range q.TopicNames {
		wanted = append(wanted, kmsg.DeleteTopicsRequestTopic{Topic: &name})
	}
	wanted = append(wanted, q.Topics...)

	for _, t := range wanted {
		out := kmsg.DeleteTopicsResponseTopic{Topic: t.Topic, TopicID: t.TopicID}
		switch {
		case t.Topic != nil:
			if err := s.engine.DeleteStream(r.ctx, *t.Topic); err != nil {
				out.ErrorCode = int16(codeOf(err))
			}
		case !domain.ID(t.TopicID).IsZero():
			// A client that knows a stream by its id is answered in
			// the terms it used.
			stream, err := s.engine.GetStreamByID(r.ctx, domain.ID(t.TopicID))
			switch {
			case err != nil:
				out.ErrorCode = int16(errUnknownTopicID)
			default:
				name := stream.Name
				out.Topic = &name
				if err := s.engine.DeleteStream(r.ctx, name); err != nil {
					out.ErrorCode = int16(codeOf(err))
				}
			}
		default:
			out.ErrorCode = int16(errInvalidRequest)
		}
		resp.Topics = append(resp.Topics, out)
	}
	return &resp, nil
}

// describeConfigs describes the configuration of what a client asks after.
func (s *Server) describeConfigs(r *request, q *kmsg.DescribeConfigsRequest) (*kmsg.DescribeConfigsResponse, error) {
	resp := kmsg.NewDescribeConfigsResponse()
	for _, res := range q.Resources {
		out := defaults(&kmsg.DescribeConfigsResponseResource{ResourceType: res.ResourceType, ResourceName: res.ResourceName})
		switch res.ResourceType {
		case kmsg.ConfigResourceTypeTopic:
			config, err := s.engine.StreamConfig(r.ctx, res.ResourceName)
			if err != nil {
				failDescribed(out, codeOf(err), err.Error())
				break
			}
			// Every config a topic can have is described, with what the
			// stream sets over the default for it.
			for _, def := range s.topicConfigs() {
				if !wantedConfig(res.ConfigNames, def.name) {
					continue
				}
				entry := defaults(&kmsg.DescribeConfigsResponseResourceConfig{
					Name:          def.name,
					ConfigType:    def.kind,
					Documentation: &def.doc,
				})
				value, set := config[def.name]
				if set {
					entry.Source = kmsg.ConfigSourceDynamicTopicConfig
				} else {
					entry.IsDefault, entry.Source, value = true, kmsg.ConfigSourceDefaultConfig, def.def
				}
				entry.Value = &value
				out.Configs = append(out.Configs, *entry)
			}
			// And so is any other entry the stream has.
			for _, name := range slices.Sorted(maps.Keys(config)) {
				if s.topicConfigs().has(name) || !wantedConfig(res.ConfigNames, name) {
					continue
				}
				value := config[name]
				out.Configs = append(out.Configs, kmsg.DescribeConfigsResponseResourceConfig{
					Name:       name,
					Value:      &value,
					Source:     kmsg.ConfigSourceDynamicTopicConfig,
					ConfigType: kmsg.ConfigTypeString,
				})
			}
		case kmsg.ConfigResourceTypeBroker, kmsg.ConfigResourceTypeBrokerLogger:
			if res.ResourceName != strconv.Itoa(int(s.cfg.NodeID)) {
				failDescribed(out, errInvalidRequest, fmt.Sprintf("the broker is %d, and not %s", s.cfg.NodeID, res.ResourceName))
				break
			}
			for _, def := range s.brokerConfigs() {
				if !wantedConfig(res.ConfigNames, def.name) {
					continue
				}
				value := def.def
				out.Configs = append(out.Configs, kmsg.DescribeConfigsResponseResourceConfig{
					Name:          def.name,
					Value:         &value,
					Source:        kmsg.ConfigSourceDefaultConfig,
					ConfigType:    def.kind,
					Documentation: &def.doc,
				})
			}
		default:
			failDescribed(out, errInvalidRequest, fmt.Sprintf("a config is asked of a resource of type %d", res.ResourceType))
		}
		resp.Resources = append(resp.Resources, *out)
	}
	return &resp, nil
}

// failDescribed sets a resource's error in the answer of a DescribeConfigs,
// with what is wrong with it.
func failDescribed(res *kmsg.DescribeConfigsResponseResource, code errorCode, why string) {
	res.ErrorCode, res.ErrorMessage = int16(code), &why
}

// incrementalAlterConfigs changes the configuration of streams.
func (s *Server) incrementalAlterConfigs(r *request, q *kmsg.IncrementalAlterConfigsRequest) (*kmsg.IncrementalAlterConfigsResponse, error) {
	resp := kmsg.NewIncrementalAlterConfigsResponse()
	for _, res := range q.Resources {
		out := defaults(&kmsg.IncrementalAlterConfigsResponseResource{ResourceType: res.ResourceType, ResourceName: res.ResourceName})
		switch {
		case res.ResourceType != kmsg.ConfigResourceTypeTopic:
			// The broker's own settings are the broker operator's to
			// change, not a client's.
			failAltered(out, errInvalidRequest, fmt.Sprintf("configs are changed on a topic, and not on a resource of type %d", res.ResourceType))
		default:
			ops, code, why := s.alterStreamConfig(r.ctx, res.ResourceName, res.Configs)
			switch {
			case code != errNone:
				failAltered(out, code, why)
			case q.ValidateOnly:
			default:
				// The engine takes the config as it was worked out to
				// be, and judges it once more itself.
				if _, err := s.engine.AlterStreamConfig(r.ctx, res.ResourceName, ops); err != nil {
					failAltered(out, codeOf(err), err.Error())
				}
			}
		}
		resp.Resources = append(resp.Resources, *out)
	}
	return &resp, nil
}

// alterStreamConfig works out the changes a client asks of a stream's config
// the way Kafka judges them. It returns them as the engine takes them, or
// the error and what is wrong with them.
func (s *Server) alterStreamConfig(ctx context.Context, name string, changes []kmsg.IncrementalAlterConfigsRequestResourceConfig) ([]domain.ConfigOp, errorCode, string) {
	config, err := s.engine.StreamConfig(ctx, name)
	if err != nil {
		return nil, codeOf(err), err.Error()
	}
	after := maps.Clone(config)
	for _, c := range changes {
		if !s.topicConfigs().has(c.Name) {
			return nil, errInvalidConfig, fmt.Sprintf("unknown topic config name: %s", c.Name)
		}
		switch c.Op {
		case kmsg.IncrementalAlterConfigOpSet:
			if c.Value == nil {
				return nil, errInvalidRequest, fmt.Sprintf("a value must be given to set config %s", c.Name)
			}
			after[c.Name] = *c.Value
		case kmsg.IncrementalAlterConfigOpDelete:
			if c.Value != nil {
				return nil, errInvalidConfig, fmt.Sprintf("no value may be given to delete config %s", c.Name)
			}
			delete(after, c.Name)
		case kmsg.IncrementalAlterConfigOpAppend, kmsg.IncrementalAlterConfigOpSubtract:
			if !s.topicConfigs().isList(c.Name) {
				return nil, errInvalidConfig, fmt.Sprintf("config %s is not a list, and cannot be added to or taken from", c.Name)
			}
			if c.Value == nil {
				return nil, errInvalidRequest, fmt.Sprintf("a value must be given to change the list of config %s", c.Name)
			}
			current, set := after[c.Name]
			if c.Op == kmsg.IncrementalAlterConfigOpAppend {
				if !set {
					return nil, errInvalidRequest, fmt.Sprintf("config %s is not set, and nothing can be added to it", c.Name)
				}
				after[c.Name] = strings.Join(appendUnique(splitList(current), splitList(*c.Value)...), ",")
			} else {
				after[c.Name] = strings.Join(removeAll(splitList(current), splitList(*c.Value)), ",")
			}
		}
	}
	// The engine's defaults take over a config that ends up empty, as they
	// do one that is deleted.
	for key, value := range after {
		if value == "" {
			delete(after, key)
		}
	}
	if err := s.engine.ValidateStreamConfig(after); err != nil {
		return nil, errInvalidConfig, err.Error()
	}
	var ops []domain.ConfigOp
	for _, key := range slices.Sorted(maps.Keys(config)) {
		if value, kept := after[key]; !kept {
			ops = append(ops, domain.ConfigOp{Name: key, Op: domain.ConfigDelete})
		} else if value != config[key] {
			ops = append(ops, domain.ConfigOp{Name: key, Op: domain.ConfigSet, Value: value})
		}
	}
	for _, key := range slices.Sorted(maps.Keys(after)) {
		if _, had := config[key]; !had {
			ops = append(ops, domain.ConfigOp{Name: key, Op: domain.ConfigSet, Value: after[key]})
		}
	}
	return ops, errNone, ""
}

// failAltered sets a resource's error in the answer of an
// IncrementalAlterConfigs, with what is wrong with it.
func failAltered(res *kmsg.IncrementalAlterConfigsResponseResource, code errorCode, why string) {
	res.ErrorCode, res.ErrorMessage = int16(code), &why
}

// wantedConfig says whether a config is asked for by name. All of them are
// when the request names none.
func wantedConfig(names []string, name string) bool {
	return len(names) == 0 || slices.Contains(names, name)
}

// splitList splits a comma-separated list into its non-empty parts.
func splitList(s string) []string {
	return slices.DeleteFunc(strings.Split(s, ","), func(item string) bool { return item == "" })
}

// appendUnique returns the list with the items it does not have yet added.
func appendUnique(list []string, items ...string) []string {
	for _, item := range items {
		if !slices.Contains(list, item) {
			list = append(list, item)
		}
	}
	return list
}

// removeAll returns the list without the items. An asterisk takes the whole
// list, as it does in Kafka.
func removeAll(list []string, items []string) []string {
	if slices.Contains(items, "*") {
		return nil
	}
	return slices.DeleteFunc(list, func(item string) bool { return slices.Contains(items, item) })
}

// configDef is one config: its type, its default, and what it does.
type configDef struct {
	name string
	kind kmsg.ConfigType
	def  string
	doc  string
}

const (
	docCleanupPolicy = "This config designates the policy for retaining old segments. Valid values are delete and compact."
	docRetentionMS   = "This config sets the retention period for a topic's data, in milliseconds."
	// noLimitMS is how a config says that nothing limits a timestamp, as
	// Kafka says it: her Long.MAX_VALUE.
	noLimitMS = "9223372036854775807"
)

// topicConfigDefs are the configs a topic has, with Kafka's types and the
// defaults she does not lend the broker a say in.
var topicConfigDefs = configDefs{
	{name: engine.ConfigCleanupPolicy, kind: kmsg.ConfigTypeList, def: "delete", doc: docCleanupPolicy},
	{name: "compression.type", kind: kmsg.ConfigTypeString, def: "producer", doc: "Specify the final compression type for a given topic."},
	{name: "delete.retention.ms", kind: kmsg.ConfigTypeLong, def: "86400000", doc: "The amount of time to retain delete tombstone markers for log compacted topics."},
	{name: "file.delete.delay.ms", kind: kmsg.ConfigTypeLong, def: "60000", doc: "The time to wait before deleting a file from the filesystem."},
	{name: "flush.messages", kind: kmsg.ConfigTypeLong, def: "9223372036854775807", doc: "This setting allows specifying an interval at which we will force an fsync of data written to the log."},
	{name: "flush.ms", kind: kmsg.ConfigTypeLong, def: "9223372036854775807", doc: "This setting allows specifying a time interval at which we will force an fsync of data written to the log."},
	{name: "follower.replication.throttled.replicas", kind: kmsg.ConfigTypeList, def: "", doc: "A list of replicas for which log replication should be throttled on the follower side."},
	{name: "index.interval.bytes", kind: kmsg.ConfigTypeInt, def: "4096", doc: "This setting controls how frequently Kafka adds an index entry to its offset index."},
	{name: "leader.replication.throttled.replicas", kind: kmsg.ConfigTypeList, def: "", doc: "A list of replicas for which log replication should be throttled on the leader side."},
	{name: "local.retention.bytes", kind: kmsg.ConfigTypeLong, def: "-2", doc: "The maximum size of local log segments that can grow for a partition before it gets eligible for deletion."},
	{name: "local.retention.ms", kind: kmsg.ConfigTypeLong, def: "-2", doc: "The number of milliseconds to keep the local log segment before it gets deleted."},
	{name: "max.compaction.lag.ms", kind: kmsg.ConfigTypeLong, def: "9223372036854775807", doc: "The maximum time a message will remain ineligible for compaction in the log."},
	{name: engine.ConfigMaxMessageBytes, kind: kmsg.ConfigTypeInt, def: "1048588", doc: "The largest record batch size allowed by Kafka, after compression if compression is enabled."},
	{name: "message.format.version", kind: kmsg.ConfigTypeString, def: "3.0-IV1", doc: "Specify the message format version the broker will use to append messages to the logs."},
	{name: engine.ConfigTimestampAfterMaxMS, kind: kmsg.ConfigTypeLong, def: noLimitMS, doc: "This configuration sets the allowable timestamp difference between the message timestamp and the broker's timestamp."},
	{name: engine.ConfigTimestampBeforeMaxMS, kind: kmsg.ConfigTypeLong, def: noLimitMS, doc: "This configuration sets the allowable timestamp difference between the broker's timestamp and the message timestamp."},
	{name: engine.ConfigTimestampDifferenceMaxMS, kind: kmsg.ConfigTypeLong, def: noLimitMS, doc: "The maximum difference allowed between the timestamp when a broker receives a message and the timestamp specified in the message."},
	{name: engine.ConfigTimestampType, kind: kmsg.ConfigTypeString, def: "CreateTime", doc: "Define whether the timestamp in the message is message create time or log append time."},
	{name: "min.cleanable.dirty.ratio", kind: kmsg.ConfigTypeDouble, def: "0.5", doc: "This configuration controls how frequently the log compactor will attempt to clean the log."},
	{name: "min.compaction.lag.ms", kind: kmsg.ConfigTypeLong, def: "0", doc: "The minimum time a message will remain uncompacted in the log."},
	{name: "min.insync.replicas", kind: kmsg.ConfigTypeInt, def: "1", doc: "When a producer sets acks to all, this configuration specifies the minimum number of replicas that must acknowledge a write."},
	{name: "preallocate", kind: kmsg.ConfigTypeBoolean, def: "false", doc: "True if we should preallocate the file on disk when creating a new log segment."},
	{name: "remote.storage.enable", kind: kmsg.ConfigTypeBoolean, def: "false", doc: "To enable tiered storage for a topic, set this configuration as true."},
	{name: engine.ConfigRetentionBytes, kind: kmsg.ConfigTypeLong, def: "-1", doc: "This configuration controls the maximum size a partition can grow to before we will discard old log segments."},
	{name: engine.ConfigRetentionMS, kind: kmsg.ConfigTypeLong, def: "604800000", doc: docRetentionMS},
	{name: "segment.bytes", kind: kmsg.ConfigTypeInt, def: "1073741824", doc: "This configuration controls the segment file size for the log."},
	{name: "segment.index.bytes", kind: kmsg.ConfigTypeInt, def: "10485760", doc: "This configuration controls the size of the index that maps offsets to file positions."},
	{name: "segment.jitter.ms", kind: kmsg.ConfigTypeLong, def: "0", doc: "The maximum random jitter subtracted from the scheduled segment roll time."},
	{name: "segment.ms", kind: kmsg.ConfigTypeLong, def: "604800000", doc: "This configuration controls the period of time after which Kafka will force the log to roll."},
	{name: "unclean.leader.election.enable", kind: kmsg.ConfigTypeBoolean, def: "false", doc: "Indicates whether to enable replicas not in the ISR set to be elected as leader as a last resort."},
	{name: "message.downconversion.enable", kind: kmsg.ConfigTypeBoolean, def: "true", doc: "This configuration controls whether down-conversion of message formats is enabled to satisfy consume requests."},
}

// configDefs is a table of configs.
type configDefs []configDef

// topicConfigs are the configs a topic has, with their defaults. Five of the
// defaults are the engine's own, which a stream that says nothing of its own
// keeps: Kafka has the broker's log.retention.ms and message.max.bytes stand
// under the topic's retention.ms and max.message.bytes, and her
// log.message.timestamp.type, log.message.timestamp.after.max.ms and
// log.message.timestamp.before.max.ms under the topic's message.timestamp.type,
// message.timestamp.after.max.ms and message.timestamp.before.max.ms.
func (s *Server) topicConfigs() configDefs {
	defs := slices.Clone(topicConfigDefs)
	for i, d := range defs {
		switch d.name {
		case engine.ConfigRetentionMS:
			defs[i].def = msOf(s.engine.Retention())
		case engine.ConfigMaxMessageBytes:
			defs[i].def = strconv.Itoa(s.engine.MaxMessageBytes())
		case engine.ConfigTimestampType:
			defs[i].def = engine.TimestampTypeName(s.engine.TimestampType())
		case engine.ConfigTimestampAfterMaxMS:
			defs[i].def = limitMSOf(s.engine.MaxTimestampSkew())
		case engine.ConfigTimestampBeforeMaxMS:
			defs[i].def = limitMSOf(s.engine.MaxTimestampLag())
		}
	}
	return defs
}

// msOf is a duration as the milliseconds a config carries it in, with -1 for
// a negative one, which is how a config keeps records for good.
func msOf(d time.Duration) string {
	if d < 0 {
		return "-1"
	}
	return strconv.FormatInt(d.Milliseconds(), 10)
}

// limitMSOf is how far from the clock a record may be stamped as the
// milliseconds a config carries it in. No limit is said as Kafka says it.
func limitMSOf(d time.Duration) string {
	if d < 0 {
		return noLimitMS
	}
	return strconv.FormatInt(d.Milliseconds(), 10)
}

func (defs configDefs) has(name string) bool {
	return slices.ContainsFunc(defs, func(d configDef) bool { return d.name == name })
}

func (defs configDefs) isList(name string) bool {
	return slices.ContainsFunc(defs, func(d configDef) bool { return d.name == name && d.kind == kmsg.ConfigTypeList })
}

// brokerConfigs are the broker's own settings, as the protocol gives them
// out: the ones clients ask after, at the values this broker runs.
func (s *Server) brokerConfigs() configDefs {
	limits := s.groups.Config()
	return configDefs{
		{name: "num.partitions", kind: kmsg.ConfigTypeInt, def: strconv.FormatInt(int64(s.engine.DefaultPartitions()), 10), doc: "The default number of log partitions per topic."},
		{name: "default.replication.factor", kind: kmsg.ConfigTypeShort, def: "1", doc: "The default replication factor for automatically created topics."},
		{name: "auto.create.topics.enable", kind: kmsg.ConfigTypeBoolean, def: strconv.FormatBool(s.engine.AutoCreateStreams()), doc: "Enable auto creation of topic on the server."},
		{name: "message.max.bytes", kind: kmsg.ConfigTypeInt, def: strconv.FormatInt(int64(s.engine.MaxMessageBytes()), 10), doc: "The largest record batch size allowed by Kafka."},
		{name: "log.message.timestamp.type", kind: kmsg.ConfigTypeString, def: engine.TimestampTypeName(s.engine.TimestampType()), doc: "Define whether the timestamp in the message is message create time or log append time."},
		{name: "log.message.timestamp.after.max.ms", kind: kmsg.ConfigTypeLong, def: limitMSOf(s.engine.MaxTimestampSkew()), doc: "This configuration sets the allowable timestamp difference between the message timestamp and the broker's timestamp."},
		{name: "log.message.timestamp.before.max.ms", kind: kmsg.ConfigTypeLong, def: limitMSOf(s.engine.MaxTimestampLag()), doc: "This configuration sets the allowable timestamp difference between the broker's timestamp and the message timestamp."},
		{name: "log.retention.ms", kind: kmsg.ConfigTypeLong, def: msOf(s.engine.Retention()), doc: docRetentionMS},
		{name: "log.retention.bytes", kind: kmsg.ConfigTypeLong, def: "-1", doc: "The maximum size of the log before deleting old segments."},
		{name: "compression.type", kind: kmsg.ConfigTypeString, def: "producer", doc: "Specify the final compression type for a given topic."},
		{name: "process.roles", kind: kmsg.ConfigTypeString, def: "broker,controller", doc: "The roles this broker plays in the cluster."},
		{name: "inter.broker.protocol.version", kind: kmsg.ConfigTypeString, def: "3.9-IV0", doc: "The version of the inter-broker protocol."},
		{name: "group.min.session.timeout.ms", kind: kmsg.ConfigTypeInt, def: strconv.FormatInt(limits.MinSessionTimeout.Milliseconds(), 10), doc: "The minimum allowed session timeout for registered consumers."},
		{name: "group.max.session.timeout.ms", kind: kmsg.ConfigTypeInt, def: strconv.FormatInt(limits.MaxSessionTimeout.Milliseconds(), 10), doc: "The maximum allowed session timeout for registered consumers."},
	}
}
