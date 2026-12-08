package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"
	"strings"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// CommitOffsets stores a group's committed positions.
func (b *Backend) CommitOffsets(ctx context.Context, name string, commits []store.OffsetCommit) ([]error, error) {
	// A commit to a partition that does not exist fails on its own; the
	// others are stored.
	return write(ctx, b.catalog, func(tx *sql.Tx) ([]error, error) {
		id, err := groupSeq(ctx, tx, name)
		if err != nil {
			return nil, err
		}
		failed := make([]error, len(commits))
		now := time.Now().UnixMilli()
		for i, c := range commits {
			failed[i] = commitOffset(ctx, tx, id, c, now)
		}
		return failed, nil
	})
}

// commitOffset stores one committed position, or reports the partition it
// cannot be stored for. The catalog alone is asked: a stream's count of its
// partitions says which exist, and no stream's file is opened for it.
func commitOffset(ctx context.Context, tx *sql.Tx, groupID int64, c store.OffsetCommit, now int64) error {
	var seq int64
	var partitions int32
	err := tx.QueryRowContext(ctx, `select seq, partitions from streams where name = ?`, c.Partition.Stream).Scan(&seq, &partitions)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return errors.New(errors.UnknownStream, "stream %q", c.Partition.Stream)
	case err != nil:
		return wrap(err)
	case c.Partition.Partition < 0 || c.Partition.Partition >= partitions:
		return errors.New(errors.UnknownPartition, "partition %d of stream %q", c.Partition.Partition, c.Partition.Stream)
	}
	var metadata sql.NullString
	if c.Metadata != nil {
		metadata = sql.NullString{String: *c.Metadata, Valid: true}
	}
	return run(ctx, tx, `
		insert into group_offsets (group_id, stream_id, partition, offset, leader_epoch, metadata, committed_at)
		values (?, ?, ?, ?, ?, ?, ?)
		on conflict (group_id, stream_id, partition) do update set
			offset = excluded.offset,
			leader_epoch = excluded.leader_epoch,
			metadata = excluded.metadata,
			committed_at = excluded.committed_at`, groupID, seq, c.Partition.Partition, c.Offset, c.LeaderEpoch, metadata, now)
}

// committedColumns are the columns of a committed position, as FetchOffsets
// reads them. The stream's name comes first, to tell partitions apart.
const committedColumns = `s.name, o.partition, o.offset, o.leader_epoch, o.metadata, o.committed_at`

// scanCommitted reads a committed position.
func scanCommitted(row interface{ Scan(dest ...any) error }) (domain.PartitionRef, store.CommittedOffset, error) {
	var ref domain.PartitionRef
	var c store.CommittedOffset
	var metadata sql.NullString
	var committedAt int64
	err := row.Scan(&ref.Stream, &ref.Partition, &c.Offset, &c.LeaderEpoch, &metadata, &committedAt)
	if err != nil {
		return ref, c, wrap(err)
	}
	c.CommittedAt = time.UnixMilli(committedAt).UTC()
	if metadata.Valid {
		note := metadata.String
		c.Metadata = &note
	}
	return ref, c, nil
}

// FetchOffsets returns a group's committed positions.
func (b *Backend) FetchOffsets(ctx context.Context, name string, partitions []domain.PartitionRef) (map[domain.PartitionRef]store.CommittedOffset, error) {
	if partitions == nil {
		// With no partitions, every position the group committed.
		return read(ctx, b.catalog, func(tx *sql.Tx) (map[domain.PartitionRef]store.CommittedOffset, error) {
			id, err := groupSeq(ctx, tx, name)
			if err != nil {
				return nil, err
			}
			rows, err := tx.QueryContext(ctx, `
				select `+committedColumns+`
				from group_offsets o join streams s on s.seq = o.stream_id
				where o.group_id = ?`, id)
			if err != nil {
				return nil, wrap(err)
			}
			defer closeRows(rows)
			committed := map[domain.PartitionRef]store.CommittedOffset{}
			for rows.Next() {
				ref, c, err := scanCommitted(rows)
				if err != nil {
					return nil, err
				}
				committed[ref] = c
			}
			return committed, wrap(rows.Err())
		})
	}
	// With partitions, every one of them is answered, whether or not the
	// group committed to it. The positions are read in one query at a
	// time, rather than one query a partition.
	return read(ctx, b.catalog, func(tx *sql.Tx) (map[domain.PartitionRef]store.CommittedOffset, error) {
		id, err := groupSeq(ctx, tx, name)
		if err != nil {
			return nil, err
		}
		committed := make(map[domain.PartitionRef]store.CommittedOffset, len(partitions))
		for _, ref := range partitions {
			committed[ref] = store.Uncommitted()
		}
		for start := 0; start < len(partitions); start += 400 {
			end := min(start+400, len(partitions))
			args := make([]any, 0, 1+2*(end-start))
			args = append(args, id)
			var where strings.Builder
			for i, ref := range partitions[start:end] {
				if i > 0 {
					where.WriteString(" or ")
				}
				where.WriteString("(s.name = ? and o.partition = ?)")
				args = append(args, ref.Stream, ref.Partition)
			}
			rows, err := tx.QueryContext(ctx, `
				select `+committedColumns+`
				from group_offsets o join streams s on s.seq = o.stream_id
				where o.group_id = ? and (`+where.String()+`)`, args...)
			if err != nil {
				return nil, wrap(err)
			}
			for rows.Next() {
				ref, c, err := scanCommitted(rows)
				if err != nil {
					_ = rows.Close()
					return nil, err
				}
				committed[ref] = c
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return nil, wrap(err)
			}
			_ = rows.Close()
		}
		return committed, nil
	})
}
