package coordinator

import (
	"context"
	stderrors "errors"
	"github.com/riverpondlabs/riverstream/domain"
	"time"
	"unicode/utf8"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// CommitRequest is a member committing the positions it has read to.
type CommitRequest struct {
	Group      string
	MemberID   string
	InstanceID string
	// Generation is the generation the member commits in. A generation
	// below zero is a commit by someone who is not of the group, which the
	// group keeps positions for alone.
	Generation int32
	Commits    []store.OffsetCommit
}

// CommitResult is the answer for one position: which partition, and why it
// was not committed.
type CommitResult struct {
	Partition domain.PartitionRef
	// Err is why the position was not committed. It is nil when it was.
	Err error
}

// Commit stores the positions a group has committed, in the order they were
// sent. A position goes in when its partition exists and its note is not too
// long; the others are refused on their own.
//
// The request is refused as a whole, and nothing is committed, when it does
// not speak for a member of the group's current generation, or when the
// group is waiting for its assignments. A commit with a generation below
// zero goes in whoever sends it, as long as the group has no members.
func (c *Coordinator) Commit(ctx context.Context, req CommitRequest) []CommitResult {
	results := make([]CommitResult, len(req.Commits))
	refuse := func(err error) []CommitResult {
		for i := range results {
			if results[i].Err == nil {
				results[i] = CommitResult{Partition: req.Commits[i].Partition, Err: err}
			}
		}
		return results
	}

	// A note has a size limit wherever it is committed to.
	var storable []store.OffsetCommit
	stored := make([]int, 0, len(req.Commits))
	for i, commit := range req.Commits {
		results[i].Partition = commit.Partition
		if commit.Metadata != nil && utf8.RuneCountInString(*commit.Metadata) > c.cfg.MaxOffsetMetadata {
			results[i].Err = errors.New(errors.OffsetMetadataTooLarge, "%d characters, and the limit is %d", utf8.RuneCountInString(*commit.Metadata), c.cfg.MaxOffsetMetadata)
			continue
		}
		storable = append(storable, commit)
		stored = append(stored, i)
	}

	g, err := c.enter(ctx, req.Group, req.Generation < 0)
	if err != nil {
		// A commit that speaks for a member is refused as by one that
		// is not there when the group itself is not.
		return refuse(noGroup(err))
	}
	defer g.mu.Unlock()
	now := time.Now()
	c.look(ctx, g, now)

	var refused error
	m := g.st.member(req.MemberID)
	switch {
	case req.Generation < 0 && g.st.State == Empty:
		// The group only keeps positions: anyone may commit to it.
	case m == nil:
		refused = errors.New(errors.UnknownMember, "member %q is not of the group", req.MemberID)
	case req.InstanceID != "" && req.InstanceID != m.InstanceID:
		refused = errors.New(errors.FencedInstance, "member %q is not instance %q", req.MemberID, req.InstanceID)
	case req.Generation != g.st.Generation:
		refused = errors.New(errors.IllegalGeneration, "generation %d, where the group is at %d", req.Generation, g.st.Generation)
	case g.st.State == CompletingRebalance:
		// The member is of a generation that has not been assigned
		// yet. What it committed to is being reassigned.
		refused = errors.Bare(errors.RebalanceInProgress)
	}
	if refused != nil {
		return refuse(refused)
	}

	failed, err := c.offsets.CommitOffsets(ctx, req.Group, storable)
	if err != nil {
		return refuse(err)
	}
	for j, i := range stored {
		if failed[j] != nil {
			results[i].Err = failed[j]
		}
	}
	return results
}

// FetchOffsets returns the positions a group has committed. With partitions
// it returns each of them, with Offset -1 where the group committed nothing;
// with none, every position the group has. A group that never committed has
// no positions, and that is not an error.
func (c *Coordinator) FetchOffsets(ctx context.Context, group string, partitions []domain.PartitionRef) (map[domain.PartitionRef]store.CommittedOffset, error) {
	committed, err := c.offsets.FetchOffsets(ctx, group, partitions)
	if stderrors.Is(err, errors.UnknownGroup) {
		committed = make(map[domain.PartitionRef]store.CommittedOffset, len(partitions))
		for _, ref := range partitions {
			committed[ref] = store.Uncommitted()
		}
		return committed, nil
	}
	return committed, err
}
