package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// How many lines cat produce puts in a batch, and how long cat consume waits
// for records when following.
const (
	produceBatchRecords = 1000
	fetchMaxWait        = 500 * time.Millisecond
)

// catRun pipes records through a topic over the Kafka protocol: "riverstream
// cat produce TOPIC" reads lines into it, and "riverstream cat consume TOPIC"
// writes its records out as lines.
func catRun(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return usageErrorf("cat needs a subcommand: produce or consume")
	}
	var opts clientOptions
	switch args[0] {
	case "produce":
		var partition int
		var key, separator string
		fs := flag.NewFlagSet("cat produce", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.flags(fs)
		fs.StringVar(&key, "key", "", "the key of every record, when they all share one")
		fs.StringVar(&separator, "key-separator", "", "a line is a key, this, and the value")
		fs.IntVar(&partition, "partition", -1, "the partition to write to; -1 has each batch placed by its keys")
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("cat produce: %v", err)
		}
		if len(positional) != 1 {
			return usageErrorf("cat produce takes the topic's name")
		}
		c, err := opts.connect(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		return produceLines(ctx, c, positional[0], partition, key, separator, stdin)
	case "consume":
		var partition int
		var from string
		var limit int
		var follow bool
		var idle time.Duration
		fs := flag.NewFlagSet("cat consume", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.flags(fs)
		fs.IntVar(&partition, "partition", -1, "the partition to read; -1 reads them all")
		fs.StringVar(&from, "from", "earliest", "where to start reading: earliest or latest")
		fs.IntVar(&limit, "limit", 0, "how many records to read before stopping; 0 is until the end")
		fs.BoolVar(&follow, "follow", false, "keep reading as records arrive")
		fs.DurationVar(&idle, "timeout", 0, "with -follow, stop after this long without a record")
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("cat consume: %v", err)
		}
		if len(positional) != 1 {
			return usageErrorf("cat consume takes the topic's name")
		}
		if from != "earliest" && from != "latest" {
			return usageErrorf("-from is %q, where it is earliest or latest", from)
		}
		c, err := opts.connect(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = c.Close() }()
		return consumeRecords(ctx, c, positional[0], partition, from == "earliest", limit, follow, idle, stdout)
	}
	return usageErrorf("cat has no subcommand %q", args[0])
}

// stdin is where cat produce reads from: the standard input, unless a test
// puts something else there.
var stdin io.Reader = os.Stdin

// produceLines reads lines into the topic, each a record: the key before
// the separator when there is one and the value after it, or the whole line
// as the value when there is none.
//
// When no partition is named, each record goes where its key places it, as
// a Kafka producer places a record by its key, so consecutive records of a
// partition go in a batch together.
func produceLines(ctx context.Context, c *kafkaclient.Client, topic string, partition int, key, separator string, in io.Reader) error {
	partitions, err := partitionsOf(ctx, c, topic)
	if err != nil {
		return err
	}
	if partition >= partitions {
		return usageErrorf("the topic has %d partitions, and none is %d", partitions, partition)
	}
	b := record.NewBuilder()
	var keys []string
	inPartition := -1
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64<<10), 16<<20)
	flush := func() error {
		if len(keys) == 0 {
			return nil
		}
		batch, err := b.Build(0, time.Now().UnixMilli())
		if err != nil {
			return err
		}
		err = produceBatch(ctx, c, topic, inPartition, batch)
		b, keys, inPartition = record.NewBuilder(), nil, -1
		return err
	}
	for scanner.Scan() {
		line := scanner.Text()
		k, v := key, line
		if separator != "" {
			if before, after, found := strings.Cut(line, separator); found {
				k, v = before, after
			}
		}
		to := partition
		if to < 0 {
			to = partitionOf(k, partitions)
		}
		if to != inPartition {
			if err := flush(); err != nil {
				return err
			}
		}
		inPartition = to
		var keyBytes []byte
		if k != "" {
			keyBytes = []byte(k)
		}
		// The batch's records are numbered from its own first.
		b.Add(int32(len(keys)), 0, keyBytes, []byte(v), nil)
		keys = append(keys, k)
		if len(keys) == produceBatchRecords {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return flush()
}

// partitionsOf is how many partitions the topic has. It asks for a topic
// nobody made to be made, when the broker is set to make one: producing to
// the topic is what cat is about to do.
func partitionsOf(ctx context.Context, c *kafkaclient.Client, topic string) (int, error) {
	meta, err := ask[*kmsg.MetadataResponse](ctx, c, &kmsg.MetadataRequest{Version: 12, AllowAutoTopicCreation: true, Topics: []kmsg.MetadataRequestTopic{{Topic: &topic}}})
	if err != nil {
		return 0, err
	}
	t := meta.Topics[0]
	if err := failed(t.ErrorCode, nil); err != nil {
		return 0, fmt.Errorf("producing to %s: %w", topic, err)
	}
	if len(t.Partitions) == 0 {
		return 0, fmt.Errorf("the topic %s has no partition", topic)
	}
	return len(t.Partitions), nil
}

// produceBatch appends the batch to the partition.
func produceBatch(ctx context.Context, c *kafkaclient.Client, topic string, partition int, batch *record.Batch) error {
	resp, err := ask[*kmsg.ProduceResponse](ctx, c, &kmsg.ProduceRequest{Version: 12, Acks: -1, Topics: []kmsg.ProduceRequestTopic{{Topic: topic, Partitions: []kmsg.ProduceRequestTopicPartition{{Partition: int32(partition), Records: batch.Bytes()}}}}})
	if err != nil {
		return err
	}
	if p := resp.Topics[0].Partitions[0]; p.ErrorCode != 0 {
		return failed(p.ErrorCode, p.ErrorMessage)
	}
	return nil
}

// partitionOf is the partition a key places a record in, as Kafka's default
// partitioner does: the key's murmur2 hash, made positive, modulo the
// partitions. A record with no key goes to the first.
func partitionOf(key string, partitions int) int {
	if key == "" {
		return 0
	}
	return int((murmur2([]byte(key)) & 0x7fffffff) % uint32(partitions))
}

// murmur2 is Kafka's variant of Murmur2, the one its Java producer hashes a
// key with.
func murmur2(data []byte) uint32 {
	const (
		seed uint32 = 0x9747b28c
		m    uint32 = 0x5bd1e995
		r           = 24
	)
	length := uint32(len(data))
	h := seed ^ length
	i := 0
	for ; i+4 <= len(data); i += 4 {
		k := uint32(data[i]) | uint32(data[i+1])<<8 | uint32(data[i+2])<<16 | uint32(data[i+3])<<24
		k *= m
		k ^= k >> r
		k *= m
		h *= m
		h ^= k
	}
	switch len(data) - i {
	case 3:
		h ^= uint32(data[i+2]) << 16
		fallthrough
	case 2:
		h ^= uint32(data[i+1]) << 8
		fallthrough
	case 1:
		h ^= uint32(data[i])
		h *= m
	}
	h ^= h >> 13
	h *= m
	h ^= h >> 15
	return h
}

// consumeRecords writes the topic's records out as lines, each the key, a
// tab, and the value, or the value alone when there is no key. It reads
// from where is asked of, to the limit and the end, and on as records arrive
// when following, until idle has passed without one.
func consumeRecords(ctx context.Context, c *kafkaclient.Client, topic string, partition int, earliest bool, limit int, follow bool, idle time.Duration, stdout io.Writer) error {
	wanted, err := startFrom(ctx, c, topic, partition, earliest)
	if err != nil {
		return err
	}
	last := time.Now()
	read := 0
	for {
		maxWait := int32(0)
		if follow {
			maxWait = int32(fetchMaxWait / time.Millisecond)
		}
		resp, err := ask[*kmsg.FetchResponse](ctx, c, &kmsg.FetchRequest{Version: 12, ReplicaID: -1, MaxWaitMillis: maxWait, MinBytes: 1, MaxBytes: 8 << 20, Topics: []kmsg.FetchRequestTopic{{Topic: topic, Partitions: wanted}}})
		if err != nil {
			return err
		}
		got := 0
		for i, p := range resp.Topics[0].Partitions {
			if err := failed(p.ErrorCode, nil); err != nil {
				return fmt.Errorf("partition %d: %w", p.Partition, err)
			}
			data := p.RecordBatches
			for len(data) > 0 {
				batch, rest, err := record.ParseFirst(data)
				if err != nil {
					return fmt.Errorf("partition %d: a batch does not read: %w", p.Partition, err)
				}
				records, err := batch.Records()
				if err != nil {
					return fmt.Errorf("partition %d: %w", p.Partition, err)
				}
				for _, r := range records {
					var err error
					if len(r.Key) == 0 {
						_, err = fmt.Fprintln(stdout, string(r.Value))
					} else {
						_, err = fmt.Fprintf(stdout, "%s\t%s\n", r.Key, r.Value)
					}
					if err != nil {
						return err
					}
					read++
					if limit > 0 && read == limit {
						return nil
					}
				}
				// The next read starts after the batch.
				wanted[i].FetchOffset = batch.LastOffset() + 1
				got += len(records)
				data = rest
			}
		}
		if got > 0 {
			last = time.Now()
		} else if !follow || (idle > 0 && time.Since(last) >= idle) {
			// Nothing more to read now, and not asked to wait for it.
			return nil
		}
	}
}

// startFrom is where to read each partition from: the start of its log, or
// its end, and only the one named when one is.
func startFrom(ctx context.Context, c *kafkaclient.Client, topic string, partition int, earliest bool) ([]kmsg.FetchRequestTopicPartition, error) {
	meta, err := ask[*kmsg.MetadataResponse](ctx, c, &kmsg.MetadataRequest{Version: 12, Topics: []kmsg.MetadataRequestTopic{{Topic: &topic}}})
	if err != nil {
		return nil, err
	}
	t := meta.Topics[0]
	if bad := failed(t.ErrorCode, nil); bad != nil {
		return nil, fmt.Errorf("consuming %s: %w", topic, bad)
	}
	at := int64(-1)
	if earliest {
		at = -2
	}
	var positions []kmsg.ListOffsetsRequestTopicPartition
	for _, p := range t.Partitions {
		if partition < 0 || p.Partition == int32(partition) {
			positions = append(positions, kmsg.ListOffsetsRequestTopicPartition{Partition: p.Partition, Timestamp: at})
		}
	}
	if len(positions) == 0 {
		return nil, usageErrorf("the topic has no partition %d", partition)
	}
	resp, err := ask[*kmsg.ListOffsetsResponse](ctx, c, &kmsg.ListOffsetsRequest{Version: 1, ReplicaID: -1, Topics: []kmsg.ListOffsetsRequestTopic{{Topic: topic, Partitions: positions}}})
	if err != nil {
		return nil, err
	}
	var wanted []kmsg.FetchRequestTopicPartition
	for _, p := range resp.Topics[0].Partitions {
		if bad := failed(p.ErrorCode, nil); bad != nil {
			return nil, fmt.Errorf("partition %d: %w", p.Partition, bad)
		}
		wanted = append(wanted, kmsg.FetchRequestTopicPartition{Partition: p.Partition, FetchOffset: p.Offset, PartitionMaxBytes: 1 << 20})
	}
	return wanted, nil
}
