package store

import (
	"context"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
)

// OffsetCommit is a position a consumer group commits to a partition.
type OffsetCommit struct {
	// Partition is the partition the position is on.
	Partition domain.PartitionRef
	// Offset is the position: the offset of the next record the group
	// will read.
	Offset int64
	// LeaderEpoch is stored and returned as given. The engine puts -1
	// there when the group sent none.
	LeaderEpoch int32
	// Metadata is the group's own note on the commit. It is nil when the
	// group sent none.
	Metadata *string
}

// CommittedOffset is a committed position as it is read back.
type CommittedOffset struct {
	// Offset is the committed position, or -1 when the group has committed
	// nothing to the partition.
	Offset int64
	// LeaderEpoch is the epoch the commit carried, or -1.
	LeaderEpoch int32
	// Metadata is the group's note on the commit, or nil.
	Metadata *string
	// CommittedAt is when the position was committed, in the backend's
	// clock. It is the zero time when nothing was committed.
	CommittedAt time.Time
}

// Uncommitted is what a partition without a commit reads back as.
func Uncommitted() CommittedOffset {
	return CommittedOffset{Offset: -1, LeaderEpoch: -1}
}

// OffsetStore holds the positions consumer groups commit to partitions.
type OffsetStore interface {
	// CommitOffsets stores the group's commits. It fails with
	// errors.UnknownGroup if the group does not exist. A commit to a
	// partition that does not exist is not stored, and its error is
	// returned in its place in the slice; the other commits are stored.
	CommitOffsets(ctx context.Context, group string, commits []OffsetCommit) ([]error, error)
	// FetchOffsets returns the group's committed positions. For every
	// partition named it returns an entry, with Offset -1 when the group
	// has committed nothing to it. With no partitions it returns every
	// position the group committed.
	FetchOffsets(ctx context.Context, group string, partitions []domain.PartitionRef) (map[domain.PartitionRef]CommittedOffset, error)
}
