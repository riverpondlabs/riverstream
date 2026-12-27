package main

import (
	"bufio"
	"context"
	stderrors "errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/riverpondlabs/riverstream"
	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/config"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
	"golang.org/x/term"
)

// userRun administers the users a broker authenticates, in the storage that
// keeps their credentials: "riverstream user add NAME", "user delete NAME"
// and "user list". A broker reads the credentials as clients authenticate,
// so a user made while it serves is let in from then on.
//
// The storage is the broker's: the one -storage names, or the one the
// broker's configuration file names when no URL does, found as the broker
// finds it. A storage held by the broker while it serves, as a Pebble store
// is, has its users made while it is stopped.
func userRun(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return usageErrorf("user needs a subcommand: add, delete or list")
	}
	switch args[0] {
	case "add":
		var opts userOptions
		var password string
		var iterations int
		fs := flag.NewFlagSet("user add", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.flags(fs)
		fs.StringVar(&password, "password", "", "the user's password; RIVERSTREAM_PASSWORD, or asked for when neither is given")
		fs.IntVar(&iterations, "iterations", auth.DefaultIterations, "how many times PBKDF2 runs over the password")
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("user add: %v", err)
		}
		if len(positional) != 1 || positional[0] == "" {
			return usageErrorf("user add takes the user's name")
		}
		name := positional[0]
		// The storage is found before the password is asked for: a file
		// the broker would refuse is refused here, and not after the
		// password is typed.
		at, err := opts.storageURL()
		if err != nil {
			return err
		}
		if password == "" {
			password = os.Getenv("RIVERSTREAM_PASSWORD")
		}
		if password == "" {
			prompted, bad := readPassword(stderr)
			if bad != nil {
				return bad
			}
			password = prompted
		}
		creds, closeStore, err := openPrincipals(ctx, at)
		if err != nil {
			return err
		}
		defer func() { _ = closeStore() }()
		for _, mechanism := range opts.named() {
			cred, err := auth.NewCredential(mechanism, password, iterations)
			if err != nil {
				return err
			}
			raw, err := cred.AppendBinary(nil)
			if err != nil {
				return err
			}
			if err := creds.UpsertPrincipal(ctx, store.PrincipalCredential{Name: name, Mechanism: mechanism, Credential: raw}); err != nil {
				return err
			}
			if err := printf(stdout, "gave %s a credential for %s\n", name, mechanism); err != nil {
				return err
			}
		}
		return nil

	case "delete":
		var opts userOptions
		fs := flag.NewFlagSet("user delete", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.flags(fs)
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("user delete: %v", err)
		}
		if len(positional) != 1 || positional[0] == "" {
			return usageErrorf("user delete takes the user's name")
		}
		name := positional[0]
		creds, closeStore, err := opts.open(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = closeStore() }()
		for _, mechanism := range opts.named() {
			err := creds.DeletePrincipal(ctx, name, mechanism)
			if stderrors.Is(err, errors.UnknownPrincipal) {
				continue
			}
			if err != nil {
				return err
			}
			if err := printf(stdout, "took back the credential %s had for %s\n", name, mechanism); err != nil {
				return err
			}
		}
		return nil

	case "list":
		var opts userOptions
		fs := flag.NewFlagSet("user list", flag.ContinueOnError)
		fs.SetOutput(stderr)
		opts.storageFlag(fs)
		positional, err := parse(fs, args[1:])
		if err != nil {
			return usageErrorf("user list: %v", err)
		}
		if len(positional) != 0 {
			return usageErrorf("user list takes no user")
		}
		creds, closeStore, err := opts.open(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = closeStore() }()
		held, err := creds.ListPrincipals(ctx)
		if err != nil {
			return err
		}
		if err := printf(stdout, "NAME\tMECHANISM\tITERATIONS\n"); err != nil {
			return err
		}
		for _, record := range held {
			var cred auth.Credential
			iterations := "?"
			if err := cred.UnmarshalBinary(record.Credential); err == nil {
				iterations = strconv.Itoa(cred.Iterations)
			}
			if err := printf(stdout, "%s\t%s\t%s\n", record.Name, record.Mechanism, iterations); err != nil {
				return err
			}
		}
		return nil
	}
	return usageErrorf("user has no subcommand %q", args[0])
}

// userOptions are what the user subcommands share: where the credentials
// are kept, and which mechanisms are spoken of.
type userOptions struct {
	storage    string
	configFile string
	mechanisms mechanismsFlag
}

// flags adds the options to the command line.
func (o *userOptions) flags(fs *flag.FlagSet) {
	o.storageFlag(fs)
	fs.Var(&o.mechanisms, "mechanism", "a SASL mechanism, repeatable: PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512; every one when none is named")
}

func (o *userOptions) storageFlag(fs *flag.FlagSet) {
	fs.StringVar(&o.storage, "storage", "", "the storage keeping the credentials, as a URL; RIVERSTREAM_STORAGE, the configuration file's, or "+config.DefaultFile().Storage.URL)
	fs.StringVar(&o.configFile, "config", "", "the configuration file naming the storage; RIVERSTREAM_CONFIG, or "+config.DefaultPath+" when it is there")
}

// named is the mechanisms asked for, and every one when none was.
func (o *userOptions) named() []string {
	if len(o.mechanisms) == 0 {
		return auth.Mechanisms
	}
	return o.mechanisms
}

// storageURL is the URL of the storage the credentials are kept in: the one
// -storage names, then the one the environment does, then the one the
// broker's configuration names, which is the default's when there is no
// file. The configuration fails here as it does for the broker, so that a
// file the broker would refuse is refused before the storage is opened.
func (o *userOptions) storageURL() (string, error) {
	if o.storage != "" {
		return o.storage, nil
	}
	if at := os.Getenv(config.EnvStorage); at != "" {
		return at, nil
	}
	loaded, err := config.Load(config.Flags{Config: o.configFile}, os.LookupEnv)
	if err != nil {
		return "", err
	}
	return loaded.StorageURL()
}

// open opens the storage the options name and returns its credentials, with
// what closes it.
func (o *userOptions) open(ctx context.Context) (store.PrincipalStore, func() error, error) {
	at, err := o.storageURL()
	if err != nil {
		return nil, func() error { return nil }, err
	}
	return openPrincipals(ctx, at)
}

// openPrincipals opens the storage at the URL and returns its credentials,
// with what closes it.
func openPrincipals(ctx context.Context, at string) (store.PrincipalStore, func() error, error) {
	none := func() error { return nil }
	backend, err := riverstream.DefaultRegistry().Open(ctx, at)
	if err != nil {
		return nil, none, err
	}
	creds, ok := store.AsPrincipalStore(backend)
	if !ok {
		_ = backend.Close()
		return nil, none, fmt.Errorf("the storage at %s keeps no credentials", at)
	}
	return creds, backend.Close, nil
}

// mechanismsFlag is a repeatable SASL mechanism.
type mechanismsFlag []string

func (m *mechanismsFlag) String() string { return strings.Join(*m, ",") }

func (m *mechanismsFlag) Set(v string) error {
	if !contains(auth.Mechanisms, v) {
		return fmt.Errorf("no mechanism %q, where the broker speaks %s", v, strings.Join(auth.Mechanisms, ", "))
	}
	*m = append(*m, v)
	return nil
}

func contains(list []string, v string) bool {
	for _, item := range list {
		if item == v {
			return true
		}
	}
	return false
}

// readPassword asks for the password, where it is not echoed when the
// terminal is one, and reads a line otherwise.
func readPassword(stderr io.Writer) (string, error) {
	if _, err := fmt.Fprint(stderr, "password: "); err != nil {
		return "", err
	}
	if term.IsTerminal(int(os.Stdin.Fd())) {
		raw, err := term.ReadPassword(int(os.Stdin.Fd()))
		if err != nil {
			return "", err
		}
		_, _ = fmt.Fprintln(stderr)
		return string(raw), nil
	}
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !stderrors.Is(err, io.EOF) {
		return "", err
	}
	return strings.TrimRight(line, "\r\n"), nil
}
