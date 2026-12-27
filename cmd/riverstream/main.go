// Command riverstream runs a Kafka-compatible message broker over an embedded
// store (SQLite by default, or Pebble), and administers it over the Kafka
// protocol.
//
// Run a broker with "riverstream serve", then list its topics with
// "riverstream topic list" or pipe records through it with "riverstream cat".
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"syscall"

	"github.com/riverpondlabs/riverstream"
)

// errUsage marks a mistake on the command line, which exits with status 2
// rather than the status 1 of a failed command.
var errUsage = errors.New("usage error")

func main() {
	os.Exit(mainRun())
}

func mainRun() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err := dispatch(ctx, os.Args[1:], os.Stdout, os.Stderr)
	switch {
	case err == nil:
		return 0
	case errors.Is(err, errUsage):
		fmt.Fprintln(os.Stderr, "riverstream:", err)
		fmt.Fprintln(os.Stderr, "run 'riverstream help' for usage")
		return 2
	default:
		fmt.Fprintln(os.Stderr, "riverstream:", err)
		return 1
	}
}

// command is one subcommand of the riverstream binary.
type command struct {
	// name is the word the user types to run the command.
	name string
	// short is the one-line summary shown by "riverstream help".
	short string
	// run executes the command with the arguments after its name.
	run func(ctx context.Context, args []string, stdout, stderr io.Writer) error
}

// allCommands returns the subcommands of the riverstream binary. It is a
// function rather than a package variable because a command's closure refers
// to lookup, which needs the command list in turn.
func allCommands() []command {
	return []command{
		{
			name:  "version",
			short: "print the version",
			run: func(_ context.Context, _ []string, stdout, _ io.Writer) error {
				_, err := fmt.Fprintln(stdout, riverstream.VersionString())
				return err
			},
		},
		{
			name:  "help",
			short: "show usage",
			run: func(_ context.Context, args []string, stdout, _ io.Writer) error {
				if len(args) > 1 {
					return usageErrorf("help: too many arguments")
				}
				if len(args) == 1 {
					c, err := lookup(args[0])
					if err != nil {
						return err
					}
					_, err = fmt.Fprintf(stdout, "riverstream %s: %s\n", c.name, c.short)
					return err
				}
				_, err := fmt.Fprint(stdout, helpText())
				return err
			},
		},
		{name: "serve", short: "run a broker until it is stopped", run: serveRun},
		{name: "topic", short: "administer a broker's topics", run: topicRun},
		{name: "cat", short: "pipe records into a topic and out of one", run: catRun},
		{name: "user", short: "administer the users a broker authenticates", run: userRun},
	}
}

const usageText = `riverstream is a Kafka-compatible message broker, backed by SQLite or Pebble.

Usage:

	riverstream <command> [arguments]

Commands:
`

func lookup(name string) (command, error) {
	for _, c := range allCommands() {
		if c.name == name {
			return c, nil
		}
	}
	return command{}, usageErrorf("unknown command %q", name)
}

// dispatch runs the command named by the first argument.
func dispatch(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		_, err := io.WriteString(stderr, helpText())
		if err != nil {
			return err
		}
		return errUsage
	}
	c, err := lookup(args[0])
	if err != nil {
		return err
	}
	return c.run(ctx, args[1:], stdout, stderr)
}

// helpText is the usage text followed by one line per command.
func helpText() string {
	all := allCommands()
	sorted := make([]command, len(all))
	copy(sorted, all)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].name < sorted[j].name })

	text := usageText
	for _, c := range sorted {
		text += fmt.Sprintf("\t%-10s %s\n", c.name, c.short)
	}
	return text
}

func usageErrorf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errUsage, fmt.Sprintf(format, args...))
}
