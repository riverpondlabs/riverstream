package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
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
	"003_migration_checksums.sql",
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
		return recordChecksums(ctx, tx)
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

// recordChecksums verifies every applied migration against its file. A
// migration whose bytes changed after it was applied is an error: the schema
// on disk is not the one this build believes it has. A checksum missing from
// an older database is filled in, so the check starts with this build.
func recordChecksums(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `select version from schema_migrations order by version`)
	if err != nil {
		return wrap(err)
	}
	defer closeRows(rows)
	var versions []int
	for rows.Next() {
		var version int
		if err := rows.Scan(&version); err != nil {
			return wrap(err)
		}
		versions = append(versions, version)
	}
	if err := rows.Err(); err != nil {
		return wrap(err)
	}
	for _, version := range versions {
		if version < 1 || version > len(migrationFiles) {
			return errors.New(errors.Unsupported, "the database records schema version %d, which this build does not have", version)
		}
		name := migrationFiles[version-1]
		data, err := migrations.ReadFile("migrations/" + name)
		if err != nil {
			return errors.Wrapf(err, errors.Unavailable, "read migration %s", name)
		}
		sum := sha256.Sum256(data)
		want := hex.EncodeToString(sum[:])
		var held string
		if err := tx.QueryRowContext(ctx, `select checksum from schema_migrations where version = ?`, version).Scan(&held); err != nil {
			return wrap(err)
		}
		switch {
		case held == "":
			if err := run(ctx, tx, `update schema_migrations set checksum = ? where version = ?`, want, version); err != nil {
				return err
			}
		case held != want:
			return errors.New(errors.Unsupported, "migration %s changed after it was applied: the database has %s, and this build has %s", name, held, want)
		}
	}
	return nil
}
