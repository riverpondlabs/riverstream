package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/riverpondlabs/riverstream"
)

func TestVersionCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := dispatch(context.Background(), []string{"version"}, &stdout, &stderr); err != nil {
		t.Fatalf("version: %v", err)
	}
	if got, want := stdout.String(), riverstream.VersionString()+"\n"; got != want {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if stderr.Len() != 0 {
		t.Errorf("stderr = %q, want empty", stderr.String())
	}
}

func TestEveryCommandIsListedByHelp(t *testing.T) {
	help := helpText()
	for _, c := range allCommands() {
		if !strings.Contains(help, c.name) {
			t.Errorf("help text does not list command %q", c.name)
		}
	}
}

func TestUnknownCommandIsAUsageError(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := dispatch(context.Background(), []string{"nope"}, &stdout, &stderr)
	if !errors.Is(err, errUsage) {
		t.Fatalf("err = %v, want a usage error", err)
	}
}

func TestNoArgumentsIsAUsageError(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := dispatch(context.Background(), nil, &stdout, &stderr)
	if !errors.Is(err, errUsage) {
		t.Fatalf("err = %v, want a usage error", err)
	}
	if !strings.Contains(stderr.String(), "Usage") {
		t.Errorf("stderr = %q, want usage text", stderr.String())
	}
}
