package store

import (
	"context"
	"net/url"
	"sync"

	"github.com/riverpondlabs/riverstream/errors"
)

// PrincipalCredential is what a user authenticates with.
type PrincipalCredential struct {
	// Name is the user's name.
	Name string
	// Mechanism is the authentication mechanism the credential is for,
	// such as "SCRAM-SHA-256".
	Mechanism string
	// Credential is the mechanism's own record of the secret, such as a
	// salt and a hash. The backend stores it as it is and does not read it.
	Credential []byte
}

// MetaClusterID is the MetaStore key that holds the id of the cluster the
// backend serves. The broker reads it at start, and sets it if it is unset.
const MetaClusterID = "cluster_id"

// MetaStore holds the backend's small settings, such as the id of the cluster
// it serves.
type MetaStore interface {
	// MetaGet returns the value of a key, or "" when it is not set.
	MetaGet(ctx context.Context, key string) (string, error)
	// MetaPut sets the value of a key.
	MetaPut(ctx context.Context, key, value string) error
}

// Options are what a backend is opened with.
type Options struct {
	// URL selects the backend by its scheme and carries the backend's own
	// settings in its path and query.
	URL *url.URL
}

// Factory opens a backend.
type Factory func(ctx context.Context, opt Options) (Store, error)

// Registry maps URL schemes to the backends that serve them.
type Registry struct {
	mu        sync.RWMutex
	factories map[string]Factory
}

// NewRegistry returns an empty Registry.
func NewRegistry() *Registry {
	return &Registry{factories: map[string]Factory{}}
}

// Register adds the backend that serves a scheme. Registering a scheme twice
// is a programming error and panics, as it is in sql.Register.
func (r *Registry) Register(scheme string, factory Factory) {
	if scheme == "" || factory == nil {
		panic("store: Register needs a scheme and a factory")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.factories == nil {
		r.factories = map[string]Factory{}
	}
	if _, dup := r.factories[scheme]; dup {
		panic("store: Register called twice for scheme " + scheme)
	}
	r.factories[scheme] = factory
}

// Open returns the backend for the URL's scheme, configured from the URL.
// It fails with errors.InvalidArgument when the URL cannot be parsed or names
// no scheme, and with errors.Unsupported when no backend serves the scheme.
func (r *Registry) Open(ctx context.Context, rawURL string) (Store, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, errors.Wrapf(err, errors.InvalidArgument, "storage URL %q", rawURL)
	}
	if u.Scheme == "" {
		return nil, errors.New(errors.InvalidArgument, "storage URL %q names no scheme", rawURL)
	}
	r.mu.RLock()
	factory := r.factories[u.Scheme]
	r.mu.RUnlock()
	if factory == nil {
		return nil, errors.New(errors.Unsupported, "no storage backend serves scheme %q", u.Scheme)
	}
	return factory(ctx, Options{URL: u})
}
