package pebble

import (
	"context"
	stderrors "errors"

	"github.com/cockroachdb/pebble/v2"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// loadGroup returns a consumer group by its name. It works on the store and
// on a snapshot.
func loadGroup(r reader, name string) (store.GroupRecord, error) {
	v, ok, err := get(r, groupKey(name))
	if err != nil {
		return store.GroupRecord{}, err
	}
	if !ok {
		return store.GroupRecord{}, errors.New(errors.UnknownGroup, "consumer group %q", name)
	}
	return decodeGroup(v, name)
}

// GetGroup returns a consumer group.
func (b *Backend) GetGroup(ctx context.Context, name string) (store.GroupRecord, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (store.GroupRecord, error) {
		return loadGroup(snap, name)
	})
}

// PutGroup stores a consumer group over the version it expects.
func (b *Backend) PutGroup(ctx context.Context, rec store.GroupRecord, expectedVersion int64) (store.GroupRecord, error) {
	return write(ctx, b, func(tx *writes) (store.GroupRecord, error) {
		current, err := loadGroup(b.db, rec.Name)
		exists := err == nil
		if err != nil && !stderrors.Is(err, errors.UnknownGroup) {
			return store.GroupRecord{}, err
		}
		// The writer is the only one, so the version read here is the
		// version written over.
		if (exists && current.Version != expectedVersion) || (!exists && expectedVersion != 0) {
			return store.GroupRecord{}, &store.ConflictError{Current: current}
		}
		if exists {
			rec.Version = current.Version + 1
		} else {
			rec.Version = 1
		}
		tx.set(groupKey(rec.Name), encodeGroup(rec))
		return rec, nil
	})
}

// DeleteGroup removes a consumer group. Its committed positions go with it.
func (b *Backend) DeleteGroup(ctx context.Context, name string) error {
	return update(ctx, b, func(tx *writes) error {
		if _, err := loadGroup(b.db, name); err != nil {
			return err
		}
		if err := unindexGroup(b.db, tx, name); err != nil {
			return err
		}
		start, end := groupRange(name)
		tx.deleteRange(start, end)
		tx.delete(groupKey(name))
		return nil
	})
}

// unindexGroup deletes, from the index by stream, the positions a group
// committed. They are found where the group keeps them.
func unindexGroup(r reader, tx *writes, group string) error {
	start, end := groupRange(group)
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return wrap(err)
	}
	defer closeIter(iter)
	for iter.First(); iter.Valid(); iter.Next() {
		_, id, partition, ok := splitOffsetKey(iter.Key())
		if !ok {
			return errors.New(errors.Unavailable, "a key in the positions of consumer group %q", group)
		}
		tx.delete(byStreamKey(id, group, partition))
	}
	return wrap(iter.Error())
}

// ListGroups lists consumer groups.
func (b *Backend) ListGroups(ctx context.Context) ([]store.GroupSummary, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) ([]store.GroupSummary, error) {
		// The groups are kept by name, so they come in order of it.
		iter, err := snap.NewIter(&pebble.IterOptions{LowerBound: []byte{groupPrefix}, UpperBound: []byte{groupPrefix + 1}})
		if err != nil {
			return nil, wrap(err)
		}
		defer closeIter(iter)
		var groups []store.GroupSummary
		var v []byte
		for iter.First(); iter.Valid(); iter.Next() {
			v, err = iter.ValueAndErr()
			if err != nil {
				return nil, wrap(err)
			}
			var g store.GroupRecord
			if g, err = decodeGroup(v, string(iter.Key()[1:])); err != nil {
				return nil, err
			}
			groups = append(groups, store.GroupSummary{Name: g.Name, ProtocolType: g.ProtocolType, State: g.State})
		}
		return groups, wrap(iter.Error())
	})
}
