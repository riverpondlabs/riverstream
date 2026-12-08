package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// groupRow is a consumer group as the table describes it.
type groupRow struct {
	// seq is the group's "seq", which group_offsets keys on.
	seq int64
	store.GroupRecord
}

// group finds a consumer group. It works on a transaction or on a pool.
func group(ctx context.Context, q rowQuerier, name string) (groupRow, error) {
	var row groupRow
	err := q.QueryRowContext(ctx, `
		select seq, name, protocol_type, state, detail, version
		from groups
		where name = ?`, name).Scan(&row.seq, &row.Name, &row.ProtocolType, &row.State, &row.Detail, &row.Version)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return row, errors.New(errors.UnknownGroup, "consumer group %q", name)
	case err != nil:
		return row, wrap(err)
	}
	return row, nil
}

// groupSeq finds a consumer group's "seq", or reports that there is no such
// group.
func groupSeq(ctx context.Context, q rowQuerier, name string) (int64, error) {
	var seq int64
	err := q.QueryRowContext(ctx, `select seq from groups where name = ?`, name).Scan(&seq)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return 0, errors.New(errors.UnknownGroup, "consumer group %q", name)
	case err != nil:
		return 0, wrap(err)
	}
	return seq, nil
}

// GetGroup returns a consumer group.
func (b *Backend) GetGroup(ctx context.Context, name string) (store.GroupRecord, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) (store.GroupRecord, error) {
		row, err := group(ctx, tx, name)
		return row.GroupRecord, err
	})
}

// PutGroup stores a consumer group over the version it expects.
func (b *Backend) PutGroup(ctx context.Context, rec store.GroupRecord, expectedVersion int64) (store.GroupRecord, error) {
	return write(ctx, b.catalog, func(tx *sql.Tx) (store.GroupRecord, error) {
		current, err := group(ctx, tx, rec.Name)
		exists := err == nil
		if err != nil && !stderrors.Is(err, errors.UnknownGroup) {
			return store.GroupRecord{}, err
		}
		// The write transaction holds the database's write lock, so the
		// version read here is the version written over.
		if (exists && current.Version != expectedVersion) || (!exists && expectedVersion != 0) {
			return store.GroupRecord{}, &store.ConflictError{Current: current.GroupRecord}
		}
		// A group with no detail stores an empty one rather than null:
		// the column takes a value, and the two read the same.
		detail := rec.Detail
		if detail == nil {
			detail = []byte{}
		}
		if exists {
			rec.Version = current.Version + 1
			err = run(ctx, tx, `
				update groups set protocol_type = ?, state = ?, detail = ?, version = ?
				where seq = ?`, rec.ProtocolType, rec.State, detail, rec.Version, current.seq)
		} else {
			rec.Version = 1
			err = run(ctx, tx, `
				insert into groups (name, protocol_type, state, detail, version)
				values (?, ?, ?, ?, 1)`, rec.Name, rec.ProtocolType, rec.State, detail)
		}
		return rec, err
	})
}

// DeleteGroup removes a consumer group. Its committed positions go with it.
func (b *Backend) DeleteGroup(ctx context.Context, name string) error {
	return update(ctx, b.catalog, func(tx *sql.Tx) error {
		return exec(ctx, tx, errors.New(errors.UnknownGroup, "consumer group %q", name), `delete from groups where name = ?`, name)
	})
}

// ListGroups lists consumer groups.
func (b *Backend) ListGroups(ctx context.Context) ([]store.GroupSummary, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) ([]store.GroupSummary, error) {
		rows, err := tx.QueryContext(ctx, `select name, protocol_type, state from groups order by name`)
		if err != nil {
			return nil, wrap(err)
		}
		defer closeRows(rows)
		var groups []store.GroupSummary
		for rows.Next() {
			var g store.GroupSummary
			if err := rows.Scan(&g.Name, &g.ProtocolType, &g.State); err != nil {
				return nil, wrap(err)
			}
			groups = append(groups, g)
		}
		return groups, wrap(rows.Err())
	})
}
