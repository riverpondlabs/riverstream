package store

import (
	"context"
	"fmt"

	"github.com/riverpondlabs/riverstream/errors"
)

// GroupRecord is a consumer group as the engine persists it.
type GroupRecord struct {
	// Name is the group's name, unique among groups.
	Name string
	// ProtocolType is the kind of members the group has, such as
	// "consumer". It is set when the first member joins.
	ProtocolType string
	// State is the group's state as the engine names it, such as "Stable".
	// It is kept beside the detail so that groups can be listed and
	// filtered by state without reading every detail.
	State string
	// Detail is the engine's own description of the group: its members,
	// its generation and its rebalance. The backend stores it as it is and
	// does not read it.
	Detail []byte
	// Version is the record's version. Every PutGroup increments it. A
	// writer that read version N may write only over version N, which is
	// how a caller that read stale state finds out.
	Version int64
}

// GroupSummary is what ListGroups returns for a group.
type GroupSummary struct {
	Name         string
	ProtocolType string
	State        string
}

// GroupStore holds consumer groups.
type GroupStore interface {
	// GetGroup returns the group's record, or errors.UnknownGroup.
	GetGroup(ctx context.Context, name string) (GroupRecord, error)
	// PutGroup stores the record in place of the stored record whose
	// version is expectedVersion, and returns the record with its new
	// version. An expectedVersion of zero creates the group. When the
	// stored record has another version, PutGroup stores nothing and
	// returns a *ConflictError that carries the record as it is stored.
	PutGroup(ctx context.Context, record GroupRecord, expectedVersion int64) (GroupRecord, error)
	// DeleteGroup removes the group with every position it committed. It
	// fails with errors.UnknownGroup.
	DeleteGroup(ctx context.Context, name string) error
	// ListGroups returns every group.
	ListGroups(ctx context.Context) ([]GroupSummary, error)
}

// ConflictError reports a write that was built on a version of a group record
// that is no longer stored.
type ConflictError struct {
	// Current is the record as it is stored.
	Current GroupRecord
}

func (e *ConflictError) Error() string {
	return fmt.Sprintf("group %q changed: its version is %d", e.Current.Name, e.Current.Version)
}

// Is makes the error match errors.Conflict.
func (e *ConflictError) Is(target error) bool {
	return target == errors.Conflict
}
