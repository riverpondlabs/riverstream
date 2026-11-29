package store

import "context"

// Store is what a storage backend provides. It is composed of small
// interfaces so that a caller can depend on only what it uses: the consumer
// group coordinator, for instance, takes a GroupStore and an OffsetStore and
// never sees a log.
type Store interface {
	StreamStore
	LogStore
	GroupStore
	OffsetStore
	ProducerStore
	MetaStore

	// Ping reports whether the backend can serve requests. The broker
	// calls it before it starts listening.
	Ping(ctx context.Context) error
	// Capabilities says which optional interfaces the backend implements.
	Capabilities() Capabilities
	// Close releases the backend's resources. A call that is in flight when
	// Close returns may fail.
	Close() error
}

// Capabilities says which optional interfaces a backend implements. The
// composition root reads it at start and refuses a feature the backend cannot
// back; CapabilitiesOf derives the same answer from the interfaces.
type Capabilities struct {
	// Principals is set when the backend implements PrincipalStore.
	Principals bool
	// Location is set when the backend implements LocationStore.
	Location bool
}

// CapabilitiesOf reports the optional interfaces a backend implements. A
// backend's own Capabilities method must say the same; storetest holds it to
// that, so the two cannot drift apart in silence.
func CapabilitiesOf(s Store) Capabilities {
	_, principals := s.(PrincipalStore)
	_, location := s.(LocationStore)
	return Capabilities{Principals: principals, Location: location}
}

// Optional interfaces that a backend may implement in addition to Store. The
// engine discovers them by type assertion.
type (
	// PrincipalStore holds the credentials users authenticate with.
	PrincipalStore interface {
		// UpsertPrincipal stores the credential, replacing the user's
		// earlier credential for the same mechanism.
		UpsertPrincipal(ctx context.Context, principal PrincipalCredential) error
		// DeletePrincipal removes the user's credential for the
		// mechanism. It fails with errors.UnknownPrincipal if there is
		// none.
		DeletePrincipal(ctx context.Context, name, mechanism string) error
		// GetPrincipal returns the user's credential for the mechanism,
		// or errors.UnknownPrincipal if there is none.
		GetPrincipal(ctx context.Context, name, mechanism string) (PrincipalCredential, error)
		// ListPrincipals returns every credential.
		ListPrincipals(ctx context.Context) ([]PrincipalCredential, error)
	}

	// LocationStore says where a backend keeps its data. A protocol whose
	// clients ask a broker after its log directories answers with it.
	LocationStore interface {
		// Location returns where the data is kept, as it is now.
		Location() Location
	}
)

// Location is where a backend keeps its data.
type Location struct {
	// Dir is the directory the data is kept in: an absolute path, or a name
	// standing for storage that is on no disk, such as ":memory:".
	Dir string
	// TotalBytes and UsableBytes are the room of the volume Dir is on: its
	// size, and what is free of it for this process. Both are -1 when Dir
	// is on no disk, or the volume cannot be told of.
	TotalBytes  int64
	UsableBytes int64
}

// AsPrincipalStore returns the backend's PrincipalStore, and whether it has
// one.
func AsPrincipalStore(s Store) (PrincipalStore, bool) {
	p, ok := s.(PrincipalStore)
	return p, ok
}

// AsLocationStore returns the backend's LocationStore, and whether it has
// one.
func AsLocationStore(s Store) (LocationStore, bool) {
	l, ok := s.(LocationStore)
	return l, ok
}
