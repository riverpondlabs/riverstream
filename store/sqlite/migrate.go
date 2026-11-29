package sqlite

import (
	"context"
	"database/sql"
	"embed"
	"time"

	"github.com/riverpondlabs/riverstream/errors"
)

//go:embed migrations/*.sql
var migrations embed.FS

// migrationFiles are the schema migrations in the order they are applied.
// The database's schema version is how many of them have been.
var migrationFiles = []string{
	"001_init.sql",
	"002_batches_by_last_offset.sql",
}

// migrate brings the database's schema up to date. It is a write transaction,
// so two backends opening one database at the same time take turns.
func (b *Backend) migrate(ctx context.Context) error {
	return update(ctx, b, func(tx *sql.Tx) error {
		if err := run(ctx, tx, `create table if not exists schema_migrations (version integer primary key, applied_at integer not null)`); err != nil {
			return err
		}
		var version int
		if err := tx.QueryRowContext(ctx, `select coalesce(max(version), 0) from schema_migrations`).Scan(&version); err != nil {
			return wrap(err)
		}
		if version > len(migrationFiles) {
			return errors.New(errors.Unsupported, "the database is at schema version %d, and this build knows up to %d", version, len(migrationFiles))
		}
		for i, name := range migrationFiles {
			if i < version {
				continue
			}
			if err := applyMigration(ctx, tx, i+1, name); err != nil {
				return err
			}
		}
		return nil
	})
}

// applyMigration runs the migration named, and records it as version.
func applyMigration(ctx context.Context, tx *sql.Tx, version int, name string) error {
	statements, err := migrations.ReadFile("migrations/" + name)
	if err != nil {
		return errors.Wrapf(err, errors.Unavailable, "read migration %s", name)
	}
	if _, err := tx.ExecContext(ctx, string(statements)); err != nil {
		return errors.Wrapf(err, errors.Unavailable, "apply migration %s", name)
	}
	return run(ctx, tx, `insert into schema_migrations (version, applied_at) values (?, ?)`, version, time.Now().UnixMilli())
}
