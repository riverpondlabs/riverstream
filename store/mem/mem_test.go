package mem

import (
	"context"
	"errors"
	"net/url"
	"testing"

	"github.com/riverpondlabs/riverstream/errs"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/storetest"
)

func TestConformance(t *testing.T) {
	storetest.Run(t, func(*testing.T) store.Store { return New() })
}

func TestFactory(t *testing.T) {
	ctx := context.Background()
	for _, rawURL := range []string{"memory://", "memory://anything"} {
		s, err := Factory(ctx, store.Options{URL: mustParse(t, rawURL)})
		if err != nil {
			t.Fatalf("Factory(%q): %v", rawURL, err)
		}
		if err := s.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}

	_, err := Factory(ctx, store.Options{URL: mustParse(t, "memory://?size=1")})
	if !errors.Is(err, errs.InvalidArgument) {
		t.Errorf("Factory with an option: err = %v, want InvalidArgument", err)
	}
}

func TestRegistry(t *testing.T) {
	r := store.NewRegistry()
	r.Register(Scheme, Factory)

	s, err := r.Open(context.Background(), "memory://")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}

	_, err = r.Open(context.Background(), "elsewhere://data")
	if !errors.Is(err, errs.Unsupported) {
		t.Errorf("Open with no backend: err = %v, want Unsupported", err)
	}
	_, err = r.Open(context.Background(), ":no-scheme")
	if !errors.Is(err, errs.InvalidArgument) {
		t.Errorf("Open with no scheme: err = %v, want InvalidArgument", err)
	}
}

func mustParse(t *testing.T, rawURL string) *url.URL {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse %q: %v", rawURL, err)
	}
	return u
}
