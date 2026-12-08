package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"

	"github.com/riverpondlabs/riverstream/errors"
)

// reclaimable is how much of one database is pages that deleted records left.
func reclaimable(ctx context.Context, d *database) (int64, error) {
	return read(ctx, d, func(tx *sql.Tx) (int64, error) {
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

// vacuumOne rewrites one database when it has more than min bytes of pages to
// give back, and returns how many bytes that gave back.
//
// The rewrite runs on the write connection, held as the one writer is: appends
// to that database wait their turn behind it rather than fail under it, and
// its readers go on reading. Other streams' files are not touched.
func vacuumOne(ctx context.Context, d *database, minReclaim int64) (int64, error) {
	before, err := reclaimable(ctx, d)
	if err != nil {
		return 0, err
	}
	if before <= minReclaim {
		return 0, nil
	}
	// A vacuum is not a transaction, and cannot run in one: it runs on the
	// write connection as Close's checkpoint does. The pages it frees are
	// measured once it is done, outside the writer's turn, for a memory
	// database reads take the same turn as writes.
	d.mu.Lock()
	_, err = d.writes.ExecContext(ctx, `vacuum`)
	d.mu.Unlock()
	if err != nil {
		return 0, wrap(err)
	}
	if !d.memory {
		// The rewrite pours the whole database through the WAL; the
		// checkpoint folds it back in and cuts the WAL down, as a close
		// does. A reader with the WAL in hand can hold the checkpoint up,
		// and what it leaves is left for the next one.
		_, _ = d.writes.ExecContext(ctx, `pragma wal_checkpoint(truncate)`)
	}
	after, err := reclaimable(ctx, d)
	if err != nil {
		return 0, err
	}
	return before - after, nil
}

// ReclaimableBytes is how much of the storage — the catalog and every stream's
// file — is pages that deleted records left. SQLite keeps them for what is
// written next rather than giving them back, so a file stays as large as it
// has ever been, and a memory database as large in the process, until a vacuum
// runs.
func (b *Backend) ReclaimableBytes(ctx context.Context) (int64, error) {
	if err := b.closedErr(); err != nil {
		return 0, err
	}
	total, err := reclaimable(ctx, b.catalog)
	if err != nil {
		return 0, err
	}
	streams, err := b.allStreams(ctx)
	if err != nil {
		return 0, err
	}
	for _, s := range streams {
		db, done, ok, err := b.logs.holdExisting(ctx, s)
		if stderrors.Is(err, errors.UnknownStream) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if !ok {
			continue
		}
		n, err := reclaimable(ctx, db)
		done()
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

// Vacuum rewrites every file in the storage — the catalog and each stream's
// file — that has more than min bytes of pages deleted records left, and
// returns how many bytes that gave back: room on the disk for a file, room in
// the process for a memory database.
//
// Each file is rewritten on its own: while one stream is vacuumed, appends to
// other streams do not wait.
func (b *Backend) Vacuum(ctx context.Context, minReclaim int64) (int64, error) {
	if err := b.closedErr(); err != nil {
		return 0, err
	}
	freed, err := vacuumOne(ctx, b.catalog, minReclaim)
	if err != nil {
		return 0, err
	}
	streams, err := b.allStreams(ctx)
	if err != nil {
		return 0, err
	}
	for _, s := range streams {
		db, done, ok, err := b.logs.holdExisting(ctx, s)
		if stderrors.Is(err, errors.UnknownStream) {
			continue
		}
		if err != nil {
			return freed, err
		}
		if !ok {
			continue
		}
		n, err := vacuumOne(ctx, db, minReclaim)
		done()
		if err != nil {
			return freed, err
		}
		freed += n
	}
	return freed, nil
}
