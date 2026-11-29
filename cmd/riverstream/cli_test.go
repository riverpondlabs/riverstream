package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// startBroker runs a broker on the memory backend at a free port, for the
// test's commands to talk to. It is stopped with the test.
func startBroker(t *testing.T, configure func(*riverstream.Config)) *riverstream.Broker {
	t.Helper()
	cfg := riverstream.DefaultConfig()
	cfg.Listeners[0].Addr = "127.0.0.1:0"
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if configure != nil {
		configure(&cfg)
	}
	b, err := riverstream.New(cfg)
	if err != nil {
		t.Fatalf("riverstream.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = b.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
		_ = b.Close()
	})
	// The broker is up once a client can ask it about the protocol.
	deadline := time.Now().Add(10 * time.Second)
	for {
		c, err := kafkaclient.Dial(ctx, b.KafkaAddr())
		if err == nil {
			_, err = c.Request(ctx, &kmsg.ApiVersionsRequest{})
			_ = c.Close()
			if err == nil {
				return b
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the broker at %s does not answer: %v", b.KafkaAddr(), err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// run is a command run with the arguments, returning what it wrote and how
// it ended.
func run(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	err := dispatch(context.Background(), args, &out, &errOut)
	return out.String(), err
}

// mustRun is run for a command that must work, failing the test when it does
// not, with what it wrote to stderr.
func mustRun(t *testing.T, args ...string) string {
	t.Helper()
	var out, errOut bytes.Buffer
	if err := dispatch(context.Background(), args, &out, &errOut); err != nil {
		t.Fatalf("riverstream %s: %v\n%s", strings.Join(args, " "), err, errOut.String())
	}
	return out.String()
}

// brokerArgs are the arguments that bring a command to the broker.
func brokerArgs(b *riverstream.Broker) []string {
	return []string{"--broker", b.KafkaAddr()}
}

func TestTopicCommands(t *testing.T) {
	b := startBroker(t, nil)
	ctx := context.Background()

	out := mustRun(t, append([]string{"topic", "create", "orders", "--partitions", "3"}, brokerArgs(b)...)...)
	if out != "created orders with 3 partitions\n" {
		t.Errorf("create wrote %q", out)
	}
	if out := mustRun(t, append([]string{"topic", "list"}, brokerArgs(b)...)...); out != "NAME\tPARTITIONS\norders\t3\n" {
		t.Errorf("list wrote %q", out)
	}
	if out := mustRun(t, append([]string{"topic", "describe", "orders"}, brokerArgs(b)...)...); out != "partition 0\tstart 0\tend 0\npartition 1\tstart 0\tend 0\npartition 2\tstart 0\tend 0\n" {
		t.Errorf("describe wrote %q", out)
	}
	// What cannot be done is an error, with what the broker said of it.
	var errOut bytes.Buffer
	if err := dispatch(ctx, append([]string{"topic", "create", "orders"}, brokerArgs(b)...), &bytes.Buffer{}, &errOut); err == nil || !strings.Contains(err.Error(), "error 36") {
		t.Errorf("creating a topic there is: %v", err)
	}
	if out := mustRun(t, append([]string{"topic", "delete", "orders"}, brokerArgs(b)...)...); out != "deleted orders\n" {
		t.Errorf("delete wrote %q", out)
	}
	// A topic there is not cannot be deleted.
	if _, err := run(t, append([]string{"topic", "delete", "nope"}, brokerArgs(b)...)...); err == nil || !strings.Contains(err.Error(), "error 3") {
		t.Errorf("deleting a topic there is not: %v", err)
	}
	if out := mustRun(t, append([]string{"topic", "list"}, brokerArgs(b)...)...); out != "NAME\tPARTITIONS\n" {
		t.Errorf("list after the delete wrote %q", out)
	}
	// A mistake on the command line is said as usage.
	for _, args := range [][]string{{"topic"}, {"topic", "bogus"}, {"topic", "create"}, {"topic", "list", "extra"}} {
		if _, err := run(t, args...); !errors.Is(err, errUsage) {
			t.Errorf("%q: %v, want a usage error", args, err)
		}
	}
	// A topic that cannot be made is refused by the broker, and said so.
	if out, err := run(t, append([]string{"topic", "create", "x", "--partitions", "0"}, brokerArgs(b)...)...); err == nil || !strings.Contains(err.Error(), "37") {
		t.Errorf("a topic with no partition: %q, %v", out, err)
	}
	// A broker there is not.
	if err := dispatch(ctx, []string{"topic", "list", "--broker", "127.0.0.1:1"}, &bytes.Buffer{}, &bytes.Buffer{}); err == nil {
		t.Error("a broker at 127.0.0.1:1 was talked to")
	}
}

func TestCatCommands(t *testing.T) {
	b := startBroker(t, nil)
	mustRun(t, append([]string{"topic", "create", "lines", "--partitions", "2"}, brokerArgs(b)...)...)

	// Lines go in: each with its key before a tab and its value after.
	saved := stdin
	stdin = strings.NewReader("a\t1\nd\t3\n")
	t.Cleanup(func() { stdin = saved })
	mustRun(t, append([]string{"cat", "produce", "lines", "--key-separator", "\t"}, brokerArgs(b)...)...)

	// And come out as they went, partition by partition.
	if out := mustRun(t, append([]string{"cat", "consume", "lines"}, brokerArgs(b)...)...); out != "a\t1\nd\t3\n" {
		t.Errorf("consume wrote %q", out)
	}
	if out := mustRun(t, append([]string{"cat", "consume", "lines", "--limit", "1"}, brokerArgs(b)...)...); out != "a\t1\n" {
		t.Errorf("consume with a limit wrote %q", out)
	}
	if out := mustRun(t, append([]string{"cat", "consume", "lines", "--partition", "1"}, brokerArgs(b)...)...); out != "d\t3\n" {
		t.Errorf("consume of partition 1 wrote %q", out)
	}
	if out := mustRun(t, append([]string{"cat", "consume", "lines", "--from", "latest"}, brokerArgs(b)...)...); out != "" {
		t.Errorf("consume from the latest wrote %q", out)
	}
	// Following an idle topic ends by the timeout.
	started := time.Now()
	if out := mustRun(t, append([]string{"cat", "consume", "lines", "--from", "latest", "--follow", "--timeout", "300ms"}, brokerArgs(b)...)...); out != "" || time.Since(started) < 250*time.Millisecond {
		t.Errorf("following wrote %q after %s", out, time.Since(started))
	}
	// Many lines go in as batches, and all come out.
	mustRun(t, append([]string{"topic", "create", "many", "--partitions", "1"}, brokerArgs(b)...)...)
	var lines strings.Builder
	for i := range 2500 {
		fmt.Fprintf(&lines, "%d\n", i)
	}
	stdin = strings.NewReader(lines.String())
	mustRun(t, append([]string{"cat", "produce", "many", "--partition", "0"}, brokerArgs(b)...)...)
	out := mustRun(t, append([]string{"cat", "consume", "many"}, brokerArgs(b)...)...)
	if n := strings.Count(out, "\n"); n != 2500 || !strings.HasPrefix(out, "0\n1\n2\n") || !strings.HasSuffix(out, "2499\n") {
		t.Errorf("%d of the lines came back", n)
	}
	for _, args := range [][]string{{"cat"}, {"cat", "bogus"}, {"cat", "produce"}, {"cat", "consume", "lines", "--from", "middle"}, {"cat", "consume", "lines", "--partition", "9"}, {"cat", "produce", "lines", "--partition", "9"}} {
		if _, err := run(t, append(args, brokerArgs(b)...)...); !errors.Is(err, errUsage) {
			t.Errorf("%q: %v, want a usage error", args, err)
		}
	}
}
