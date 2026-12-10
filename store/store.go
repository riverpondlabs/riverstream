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

// CapabilitiesOf reports the optional interfaces a backend implements. It is
// the one answer the broker and the contract suite both use, so a backend
// cannot claim a feature it does not have.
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

	// VacuumStore is a backend that can give the space deleted records left
	// back to the file it is in. A backend that keeps no file, or whose file
	// never grows past what it holds, does not implement it.
	VacuumStore interface {
		// ReclaimableBytes is how much of the backend's file is space that
		// deleted records left, which a vacuum would give back.
		ReclaimableBytes(ctx context.Context) (int64, error)
		// Vacuum rewrites every file in the backend that has more than
		// minReclaim bytes of space deleted records left, and returns how many
		// bytes that gave back. A caller may hold it up as long as a rewrite
		// takes.
		Vacuum(ctx context.Context, minReclaim int64) (int64, error)
	}

	// LogFileStore is a backend that keeps each stream's log in a file of
	// its own, and can say how many of those files it holds open now. It is
	// what the operations endpoint reads its open-file gauge from.
	LogFileStore interface {
		// OpenLogFiles is how many stream log files the backend holds open
		// now.
		OpenLogFiles() int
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

// AsVacuumStore returns the backend's VacuumStore, and whether it has one.
func AsVacuumStore(s Store) (VacuumStore, bool) {
	v, ok := s.(VacuumStore)
	return v, ok
}

// AsLogFileStore returns the backend's LogFileStore, and whether it has one.
func AsLogFileStore(s Store) (LogFileStore, bool) {
	l, ok := s.(LogFileStore)
	return l, ok
}
