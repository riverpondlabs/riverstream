package mem

import (
	"context"
	stderrors "errors"
	"net/url"
	"testing"

	"github.com/riverpondlabs/riverstream/errors"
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
	if !stderrors.Is(err, errors.InvalidArgument) {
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
	if !stderrors.Is(err, errors.Unsupported) {
		t.Errorf("Open with no backend: err = %v, want Unsupported", err)
	}
	_, err = r.Open(context.Background(), ":no-scheme")
	if !stderrors.Is(err, errors.InvalidArgument) {
		t.Errorf("Open with no scheme: err = %v, want InvalidArgument", err)
	}
}

// Location says the data is in memory, where there is no volume to tell of.
func TestLocation(t *testing.T) {
	l, ok := store.AsLocationStore(New())
	if !ok {
		t.Fatal("the backend says nowhere")
	}
	if where := l.Location(); where != (store.Location{Dir: ":memory:", TotalBytes: -1, UsableBytes: -1}) {
		t.Errorf("Location = %+v, want nowhere on a disk", where)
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
