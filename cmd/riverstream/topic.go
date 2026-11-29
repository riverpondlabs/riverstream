package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// topicRun administers topics over the Kafka protocol: "riverstream topic
// list", "create", "delete" and "describe".
func topicRun(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return usageErrorf("topic needs a subcommand: list, create, delete or describe")
	}
	var opts clientOptions
	switch args[0] {
	case "list":
		fs := flag.NewFlagSet("topic list", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.flags(fs)
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("topic list: %v", err)
		}
		if len(positional) != 0 {
			return usageErrorf("topic list takes no topic")
		}
		c, err := opts.connect(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		return listTopics(ctx, c, stdout)
	case "create":
		var partitions int
		var configs listFlag
		fs := flag.NewFlagSet("topic create", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.flags(fs)
		fs.IntVar(&partitions, "partitions", -1, "how many partitions the topic has")
		fs.Var(&configs, "config", "a topic config as NAME=VALUE, repeatable")
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("topic create: %v", err)
		}
		if len(positional) != 1 {
			return usageErrorf("topic create takes the topic's name")
		}
		c, err := opts.connect(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		return createTopic(ctx, c, positional[0], partitions, configs, stdout)
	case "delete":
		fs := flag.NewFlagSet("topic delete", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.flags(fs)
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("topic delete: %v", err)
		}
		if len(positional) == 0 {
			return usageErrorf("topic delete takes the topics' names")
		}
		c, err := opts.connect(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		return deleteTopics(ctx, c, positional, stdout)
	case "describe":
		var withConfigs bool
		fs := flag.NewFlagSet("topic describe", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.flags(fs)
		fs.BoolVar(&withConfigs, "configs", false, "tell of the topic's configs too")
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("topic describe: %v", err)
		}
		if len(positional) != 1 {
			return usageErrorf("topic describe takes the topic's name")
		}
		c, err := opts.connect(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		return describeTopic(ctx, c, positional[0], withConfigs, stdout)
	}
	return usageErrorf("topic has no subcommand %q", args[0])
}

// listFlag is a repeatable NAME=VALUE flag.
type listFlag []string

func (l *listFlag) String() string { return strings.Join(*l, ",") }

func (l *listFlag) Set(v string) error {
	if !strings.Contains(v, "=") {
		return fmt.Errorf("%q is not NAME=VALUE", v)
	}
	*l = append(*l, v)
	return nil
}

// ask sends a request and returns the answer, read as the response P.
func ask[P kmsg.Response](ctx context.Context, c *kafkaclient.Client, req kmsg.Request) (P, error) {
	resp, err := c.Request(ctx, req)
	if err != nil {
		var none P
		return none, err
	}
	out, ok := resp.(P)
	if !ok {
		return out, fmt.Errorf("the %s answer came as %T", kmsg.NameForKey(req.Key()), resp)
	}
	return out, nil
}

// printf writes to the output, and fails the command when it cannot: a
// client that has stopped reading ends the command.
func printf(out io.Writer, format string, args ...any) error {
	_, err := fmt.Fprintf(out, format, args...)
	return err
}

// failed is a response's top-level error, if it carries one.
func failed(code int16, message *string) error {
	if code == 0 {
		return nil
	}
	if message != nil {
		return fmt.Errorf("the broker answered error %d: %s", code, *message)
	}
	return fmt.Errorf("the broker answered error %d", code)
}

func listTopics(ctx context.Context, c *kafkaclient.Client, stdout io.Writer) error {
	meta, err := ask[*kmsg.MetadataResponse](ctx, c, &kmsg.MetadataRequest{Version: 12})
	if err != nil {
		return err
	}
	if err := failed(meta.ErrorCode, nil); err != nil {
		return err
	}
	if err := printf(stdout, "NAME\tPARTITIONS\n"); err != nil {
		return err
	}
	for _, t := range meta.Topics {
		if t.Topic != nil {
			if err := printf(stdout, "%s\t%d\n", *t.Topic, len(t.Partitions)); err != nil {
				return err
			}
		}
	}
	return nil
}

func createTopic(ctx context.Context, c *kafkaclient.Client, name string, partitions int, configs []string, stdout io.Writer) error {
	t := kmsg.CreateTopicsRequestTopic{Topic: name, NumPartitions: int32(partitions), ReplicationFactor: 1}
	for _, kv := range configs {
		k, v, _ := strings.Cut(kv, "=")
		t.Configs = append(t.Configs, kmsg.CreateTopicsRequestTopicConfig{Name: k, Value: &v})
	}
	// Version 1 and after tell of the topic made; version 0 does not.
	resp, err := ask[*kmsg.CreateTopicsResponse](ctx, c, &kmsg.CreateTopicsRequest{Version: 7, Topics: []kmsg.CreateTopicsRequestTopic{t}})
	if err != nil {
		return err
	}
	out := resp.Topics[0]
	if err := failed(out.ErrorCode, out.ErrorMessage); err != nil {
		return fmt.Errorf("creating %s: %w", name, err)
	}
	return printf(stdout, "created %s with %d partitions\n", name, out.NumPartitions)
}

func deleteTopics(ctx context.Context, c *kafkaclient.Client, names []string, stdout io.Writer) error {
	var topics []kmsg.DeleteTopicsRequestTopic
	for _, name := range names {
		topics = append(topics, kmsg.DeleteTopicsRequestTopic{Topic: &name})
	}
	// Version 6 and after name topics in the one form, by name here.
	resp, err := ask[*kmsg.DeleteTopicsResponse](ctx, c, &kmsg.DeleteTopicsRequest{Version: 6, Topics: topics})
	if err != nil {
		return err
	}
	for i, out := range resp.Topics {
		if err := failed(out.ErrorCode, nil); err != nil {
			return fmt.Errorf("deleting %s: %w", names[i], err)
		}
		if err := printf(stdout, "deleted %s\n", names[i]); err != nil {
			return err
		}
	}
	return nil
}

// describeTopic tells of a topic: its partitions with where their logs start
// and end, and its configs when asked.
func describeTopic(ctx context.Context, c *kafkaclient.Client, name string, withConfigs bool, stdout io.Writer) error {
	meta, err := ask[*kmsg.MetadataResponse](ctx, c, &kmsg.MetadataRequest{Version: 12, Topics: []kmsg.MetadataRequestTopic{{Topic: &name}}})
	if err != nil {
		return err
	}
	topic := meta.Topics[0]
	if err := failed(topic.ErrorCode, nil); err != nil {
		return fmt.Errorf("describing %s: %w", name, err)
	}
	// Where each partition's log starts, from the first pass, to be told
	// with where it ends from the second.
	start := map[int32]int64{}
	for _, earliest := range []bool{true, false} {
		at := int64(-1)
		if earliest {
			at = -2
		}
		var partitions []kmsg.ListOffsetsRequestTopicPartition
		for _, p := range topic.Partitions {
			partitions = append(partitions, kmsg.ListOffsetsRequestTopicPartition{Partition: p.Partition, Timestamp: at})
		}
		resp, err := ask[*kmsg.ListOffsetsResponse](ctx, c, &kmsg.ListOffsetsRequest{Version: 1, ReplicaID: -1, Topics: []kmsg.ListOffsetsRequestTopic{{Topic: name, Partitions: partitions}}})
		if err != nil {
			return err
		}
		for _, p := range resp.Topics[0].Partitions {
			if err := failed(p.ErrorCode, nil); err != nil {
				return fmt.Errorf("partition %d: %w", p.Partition, err)
			}
			if earliest {
				start[p.Partition] = p.Offset
				continue
			}
			if err := printf(stdout, "partition %d\tstart %d\tend %d\n", p.Partition, start[p.Partition], p.Offset); err != nil {
				return err
			}
		}
	}
	if withConfigs {
		resp, err := ask[*kmsg.DescribeConfigsResponse](ctx, c, &kmsg.DescribeConfigsRequest{Resources: []kmsg.DescribeConfigsRequestResource{{ResourceType: kmsg.ConfigResourceTypeTopic, ResourceName: name}}})
		if err != nil {
			return err
		}
		for _, entry := range resp.Resources[0].Configs {
			if !entry.IsDefault && entry.Value != nil {
				if err := printf(stdout, "config %s\t%s\n", entry.Name, *entry.Value); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
