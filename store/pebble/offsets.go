package pebble

import (
	"context"
	stderrors "errors"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// CommitOffsets stores a group's committed positions.
func (b *Backend) CommitOffsets(ctx context.Context, name string, commits []store.OffsetCommit) ([]error, error) {
	// A commit to a partition that does not exist fails on its own; the
	// others are stored.
	return write(ctx, b, func(tx *writes) ([]error, error) {
		if _, err := loadGroup(b.db, name); err != nil {
			return nil, err
		}
		failed := make([]error, len(commits))
		now := time.Now().UTC()
		for i, c := range commits {
			p, err := partition(b.db, c.Partition)
			if err != nil {
				failed[i] = err
				continue
			}
			// The position is kept by the group, and indexed by the
			// stream, so that a stream that is deleted finds it.
			tx.set(offsetKey(name, p.id, c.Partition.Partition), encodeCommit(store.CommittedOffset{
				Offset:      c.Offset,
				LeaderEpoch: c.LeaderEpoch,
				Metadata:    c.Metadata,
				CommittedAt: now,
			}))
			tx.set(byStreamKey(p.id, name, c.Partition.Partition), nil)
		}
		return failed, nil
	})
}

// position returns a group's committed position to a partition, if the group
// committed one.
func position(r reader, group string, id domain.ID, partition int32) (store.CommittedOffset, bool, error) {
	v, ok, err := get(r, offsetKey(group, id, partition))
	if err != nil || !ok {
		return store.CommittedOffset{}, false, err
	}
	c, err := decodeCommit(v)
	return c, err == nil, err
}

// FetchOffsets returns a group's committed positions.
func (b *Backend) FetchOffsets(ctx context.Context, name string, partitions []domain.PartitionRef) (map[domain.PartitionRef]store.CommittedOffset, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (map[domain.PartitionRef]store.CommittedOffset, error) {
		if _, err := loadGroup(snap, name); err != nil {
			return nil, err
		}
		if partitions == nil {
			// With no partitions, every position the group committed.
			return committedPositions(snap, name)
		}
		// With partitions, every one of them is answered, whether or not
		// the group committed to it.
		committed := make(map[domain.PartitionRef]store.CommittedOffset, len(partitions))
		for _, ref := range partitions {
			committed[ref] = store.Uncommitted()
			p, err := partition(snap, ref)
			if err != nil {
				if stderrors.Is(err, errors.UnknownStream) || stderrors.Is(err, errors.UnknownPartition) {
					continue
				}
				return nil, err
			}
			c, ok, err := position(snap, name, p.id, ref.Partition)
			if err != nil {
				return nil, err
			}
			if ok {
				committed[ref] = c
			}
		}
		return committed, nil
	})
}

// committedPositions returns every position a group committed. Its keys
// name the streams by their ids, so each stream's name is looked up once.
func committedPositions(r reader, group string) (map[domain.PartitionRef]store.CommittedOffset, error) {
	start, end := groupRange(group)
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return nil, wrap(err)
	}
	defer closeIter(iter)
	committed := map[domain.PartitionRef]store.CommittedOffset{}
	names := map[domain.ID]string{}
	var raw []byte
	var stream string
	for iter.First(); iter.Valid(); iter.Next() {
		_, id, partition, ok := splitOffsetKey(iter.Key())
		if !ok {
			return nil, errors.New(errors.Unavailable, "a key in the positions of consumer group %q", group)
		}
		raw, err = iter.ValueAndErr()
		if err != nil {
			return nil, wrap(err)
		}
		var c store.CommittedOffset
		if c, err = decodeCommit(raw); err != nil {
			return nil, err
		}
		if stream, err = streamName(r, names, id); err != nil {
			return nil, err
		}
		committed[domain.PartitionRef{Stream: stream, Partition: partition}] = c
	}
	return committed, wrap(iter.Error())
}

// streamName returns a stream's name for its id, keeping it in names for the
// next time it is asked for. A position is never kept to a stream that is
// gone, so a name that is not there is a record out of order.
func streamName(r reader, names map[domain.ID]string, id domain.ID) (string, error) {
	if name, ok := names[id]; ok {
		return name, nil
	}
	v, ok, err := get(r, streamIDKey(id))
	if err != nil {
		return "", err
	}
	if !ok {
		return "", errors.New(errors.Unavailable, "a position is committed to stream %s, which is not kept", id)
	}
	names[id] = string(v)
	return string(v), nil
}
