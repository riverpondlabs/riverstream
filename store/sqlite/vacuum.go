package sqlite

import (
	"context"
	"database/sql"
)

// ReclaimableBytes is how much of the database is pages that deleted records
// left. SQLite keeps them for what is written next rather than giving them
// back, so a file stays as large as it has ever been, and a memory database
// as large in the process, until a vacuum runs.
func (b *Backend) ReclaimableBytes(ctx context.Context) (int64, error) {
	return read(ctx, b, func(tx *sql.Tx) (int64, error) {
		var size, pages int64
		if err := tx.QueryRowContext(ctx, `pragma page_size`).Scan(&size); err != nil {
			return 0, wrap(err)
		}
		if err := tx.QueryRowContext(ctx, `pragma freelist_count`).Scan(&pages); err != nil {
			return 0, wrap(err)
		}
		return pages * size, nil
	})
}

// Vacuum rewrites the database so that it gives up the pages deleted records
// left, and returns how many bytes that gave back: room on the disk for a
// file, room in the process for a memory database.
//
// The rewrite runs on the write connection, held as the one writer is:
// appends wait their turn behind it rather than fail under it, and the
// readers, which the WAL keeps off the writer's way, go on reading. It takes
// as long as the database is large, however little there is to give back.
func (b *Backend) Vacuum(ctx context.Context) (int64, error) {
	if err := b.closedErr(); err != nil {
		return 0, err
	}
	before, err := b.ReclaimableBytes(ctx)
	if err != nil {
		return 0, err
	}
	// A vacuum is not a transaction, and cannot run in one: it runs on the
	// write connection as Close's checkpoint does. The pages it frees are
	// measured once it is done, outside the writer's turn, for a memory
	// database reads take the same turn as writes.
	b.mu.Lock()
	_, err = b.writes.ExecContext(ctx, `vacuum`)
	b.mu.Unlock()
	if err != nil {
		return 0, wrap(err)
	}
	if !b.memory {
		// The rewrite pours the whole database through the WAL; the
		// checkpoint folds it back in and cuts the WAL down, as a close
		// does. A reader with the WAL in hand can hold the checkpoint up,
		// and what it leaves is left for the next one.
		_, _ = b.writes.ExecContext(ctx, `pragma wal_checkpoint(truncate)`)
	}
	after, err := b.ReclaimableBytes(ctx)
	if err != nil {
		return 0, err
	}
	return before - after, nil
}
