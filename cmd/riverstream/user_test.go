package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream"
	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/config"
	"github.com/riverpondlabs/riverstream/internal/kafkaclient"
	"github.com/riverpondlabs/riverstream/store"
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

// The user commands keep their credentials in the storage the broker's
// configuration names when no URL does: the file -config names, the one the
// environment does, or the one at the default path. A URL names the storage
// in full, over the file's.
func TestUserCommandsReadTheConfiguration(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	// A backend named by its name, as a file says it: the one a broker
	// holds while it serves, so its users are made while it is stopped.
	at := "pebble:" + filepath.ToSlash(filepath.Join(dir, "stream"))
	file := filepath.Join(dir, "broker.yaml")
	yaml := "storage:\n  backend: pebble\n  pebble:\n    dir: " + filepath.ToSlash(filepath.Join(dir, "stream")) + "\n"
	if err := os.WriteFile(file, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}

	mustRun(t, "user", "add", "dave", "--password", "open-sesame", "--config", file)
	want := "NAME\tMECHANISM\tITERATIONS\ndave\tPLAIN\t4096\ndave\tSCRAM-SHA-256\t4096\ndave\tSCRAM-SHA-512\t4096\n"
	if out := mustRun(t, "user", "list", "--config", file); out != want {
		t.Errorf("list wrote %q", out)
	}
	// The credentials are in the storage the file names, where the broker
	// the file configures reads them.
	backend, err := riverstream.DefaultRegistry().Open(ctx, at)
	if err != nil {
		t.Fatalf("open the storage the file names: %v", err)
	}
	principals, ok := store.AsPrincipalStore(backend)
	if !ok {
		t.Fatal("the Pebble backend keeps no credentials")
	}
	held, err := principals.ListPrincipals(ctx)
	if err != nil || len(held) != 3 || held[0].Name != "dave" {
		t.Errorf("the storage the file names holds %+v, %v; want dave's three credentials", held, err)
	}
	if err := backend.Close(); err != nil {
		t.Errorf("close the storage: %v", err)
	}
	// A URL on the command line is the storage in full, over the file's.
	other := "sqlite:" + filepath.Join(dir, "other.db")
	if out := mustRun(t, "user", "list", "--config", file, "--storage", other); out != "NAME\tMECHANISM\tITERATIONS\n" {
		t.Errorf("with a URL of its own, list read the file's storage and wrote %q", out)
	}

	// The file the environment names is read too.
	t.Run("the file the environment names", func(t *testing.T) {
		t.Setenv(config.EnvConfig, file)
		if out := mustRun(t, "user", "delete", "dave", "--mechanism", "PLAIN"); out != "took back the credential dave had for PLAIN\n" {
			t.Errorf("delete wrote %q", out)
		}
	})

	// With nothing naming a file, the one at the default path is read, and
	// it says the storage as a URL or as a backend, as it likes.
	t.Run("the file at the default path", func(t *testing.T) {
		home := t.TempDir()
		t.Chdir(home)
		db := filepath.ToSlash(filepath.Join(home, "riverstream.db"))
		if err := os.WriteFile(config.DefaultPath, []byte("storage:\n  backend: sqlite\n  sqlite:\n    path: "+db+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		mustRun(t, "user", "add", "erin", "--password", "open-sesame", "--mechanism", "PLAIN")
		if out := mustRun(t, "user", "list"); out != "NAME\tMECHANISM\tITERATIONS\nerin\tPLAIN\t4096\n" {
			t.Errorf("list wrote %q", out)
		}
		if _, err := os.Stat(db); err != nil {
			t.Errorf("the database the default file names was not made: %v", err)
		}
	})

	// A file the broker would refuse is refused before the password is
	// asked for.
	t.Run("a file the broker would refuse", func(t *testing.T) {
		broken := filepath.Join(dir, "broken.yaml")
		if err := os.WriteFile(broken, []byte("storage:\n  backend: pebble\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		saved := stdin
		stdin = strings.NewReader("typed-in\n")
		t.Cleanup(func() { stdin = saved })
		var out, errOut bytes.Buffer
		err := dispatch(context.Background(), []string{"user", "add", "frank", "--config", broken}, &out, &errOut)
		if err == nil || !strings.Contains(err.Error(), "without a pebble.dir") {
			t.Errorf("add over the file gave %v, want the file's fault", err)
		}
		if out.String() != "" || errOut.String() != "" {
			t.Errorf("add over the file wrote %q and %q: it asked for a password before it read the file", out.String(), errOut.String())
		}
	})
}
