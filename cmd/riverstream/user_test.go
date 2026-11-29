package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream"
	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
)

func TestUserCommands(t *testing.T) {
	// The credentials are kept in a storage of their own, as they are when
	// a broker serves from one and its users are made meanwhile.
	storage := "sqlite:" + filepath.Join(t.TempDir(), "riverstream.db")
	at := []string{"--storage", storage}

	out := mustRun(t, append([]string{"user", "add", "alice", "--password", "open-sesame"}, at...)...)
	if want := "gave alice a credential for PLAIN\ngave alice a credential for SCRAM-SHA-256\ngave alice a credential for SCRAM-SHA-512\n"; out != want {
		t.Errorf("add wrote %q", out)
	}
	mustRun(t, append([]string{"user", "add", "bob", "--mechanism", "PLAIN", "--password", "other"}, at...)...)
	out = mustRun(t, append([]string{"user", "list"}, at...)...)
	if lines := strings.Split(strings.TrimSpace(out), "\n"); len(lines) != 5 || lines[0] != "NAME\tMECHANISM\tITERATIONS" {
		t.Errorf("list wrote %q", out)
	}
	// PLAIN keeps no credential, only what the password derives: none of
	// them hold it.
	if strings.Contains(out, "open-sesame") || strings.Contains(out, "other") || !strings.Contains(out, "4096") {
		t.Errorf("list wrote %q", out)
	}
	out = mustRun(t, append([]string{"user", "delete", "alice", "--mechanism", "PLAIN"}, at...)...)
	if out != "took back the credential alice had for PLAIN\n" {
		t.Errorf("delete wrote %q", out)
	}
	out = mustRun(t, append([]string{"user", "delete", "alice"}, at...)...)
	if out != "took back the credential alice had for SCRAM-SHA-256\ntook back the credential alice had for SCRAM-SHA-512\n" {
		t.Errorf("delete of what is left wrote %q", out)
	}
	out = mustRun(t, append([]string{"user", "list"}, at...)...)
	if out != "NAME\tMECHANISM\tITERATIONS\nbob\tPLAIN\t4096\n" {
		t.Errorf("list wrote %q", out)
	}
	for _, args := range [][]string{{"user"}, {"user", "bogus"}, {"user", "add"}, {"user", "add", "x", "--mechanism", "GSSAPI"}, {"user", "delete"}, {"user", "list", "extra"}} {
		if _, err := run(t, append(args, at...)...); !errors.Is(err, errUsage) {
			t.Errorf("%q: %v, want a usage error", args, err)
		}
	}
	// A password is asked for when none is given: read from the input,
	// which here is not a terminal.
	saved := stdin
	stdin = strings.NewReader("from-stdin\n")
	t.Cleanup(func() { stdin = saved })
	mustRun(t, append([]string{"user", "add", "carol", "--mechanism", "PLAIN"}, at...)...)

	// A broker over the storage lets bob and carol in, by their passwords,
	// and nobody else. The broker was made before they were: a user made
	// while it serves is let in from then on.
	cfg := riverstream.DefaultConfig()
	cfg.Storage.URL = storage
	cfg.Listeners[0].Addr = "127.0.0.1:0"
	cfg.Listeners[0].Auth = &auth.Config{}
	b, err := riverstream.New(cfg)
	if err != nil {
		t.Fatal(err)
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
	time.Sleep(100 * time.Millisecond)
	for name, password := range map[string]string{"bob": "other", "carol": "from-stdin"} {
		c, err := kafkaclient.Dial(ctx, b.KafkaAddr())
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Authenticate(ctx, kafkaclient.Credentials{Mechanism: auth.Plain, User: name, Password: password}); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		c.Close()
	}
	c, _ := kafkaclient.Dial(ctx, b.KafkaAddr())
	if err := c.Authenticate(ctx, kafkaclient.Credentials{Mechanism: auth.Plain, User: "bob", Password: "wrong"}); err == nil {
		t.Error("bob was let in with a wrong password")
	}
	c.Close()
}
