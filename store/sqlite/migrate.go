package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"encoding/hex"
	"strconv"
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
	"004_logs_in_their_own_files.sql",
}

// oneFileThrough is the last schema version that kept the log of every stream
// in the catalog's own file.
const oneFileThrough = 3

// migrate brings the catalog's schema up to date. It is a write transaction,
// so two processes opening one storage at the same time take turns.
//
// A database of the versions that kept every log in the one file is refused
// when it holds a stream: the logs are not moved into their files, and one
// left behind would be lost in silence. One that holds none is brought along,
// with its users and its cluster id.
func (b *Backend) migrate(ctx context.Context) error {
	var dropped bool
	err := update(ctx, b.catalog, func(tx *sql.Tx) error {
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
		if version >= 1 && version <= oneFileThrough {
			var streams int
			if err := tx.QueryRowContext(ctx, `select count(*) from streams`).Scan(&streams); err != nil {
				return wrap(err)
			}
			if streams > 0 {
				return errors.New(errors.Unsupported, "the database is at schema version %d, with the logs of %d streams in the one file; this version keeps a file a stream and does not move them, so it starts on an empty storage", version, streams)
			}
		}
		for i, name := range migrationFiles {
			if i < version {
				continue
			}
			if err := applyMigration(ctx, tx, i+1, name); err != nil {
				return err
			}
			if i+1 == oneFileThrough+1 {
				dropped = true
			}
		}
		return recordChecksums(ctx, tx)
	})
	if err != nil {
		return err
	}
	if dropped {
		// Dropping the log tables from the catalog leaves their pages on the
		// freelist; a vacuum right away leaves a fresh catalog with none.
		b.catalog.mu.Lock()
		_, _ = b.catalog.writes.ExecContext(ctx, `vacuum`)
		b.catalog.mu.Unlock()
	}
	return nil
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

//go:embed logmigrations/*.sql
var logMigrations embed.FS

// logMigrationFiles are a stream's file's schema migrations in the order they
// are applied. A file's schema version is how many of them it has had, which
// it keeps in its user_version.
var logMigrationFiles = []string{
	"001_init.sql",
}

// migrateLog brings a stream's file's schema up to date. A file written by a
// later version of riverstream, with a migration this one does not have, is
// refused rather than damaged. A file that is up to date is only read: its
// version is looked at in a read, and no write transaction is taken. A file
// that was written to on opening would have a WAL to fold into it on closing,
// and a stream's file is opened for most of the looks at its partitions.
func migrateLog(ctx context.Context, d *database) error {
	version, err := logSchemaVersion(ctx, d)
	if err != nil {
		return err
	}
	if version > len(logMigrationFiles) {
		return logFromLaterBuild(version)
	}
	if version == len(logMigrationFiles) {
		return nil
	}
	return update(ctx, d, func(tx *sql.Tx) error {
		version, err := logSchemaVersionOf(ctx, tx)
		if err != nil {
			return err
		}
		if version > len(logMigrationFiles) {
			return logFromLaterBuild(version)
		}
		for i, name := range logMigrationFiles {
			if i < version {
				continue
			}
			statements, err := logMigrations.ReadFile("logmigrations/" + name)
			if err != nil {
				return errors.Wrapf(err, errors.Unavailable, "read migration %s", name)
			}
			if _, err := tx.ExecContext(ctx, string(statements)); err != nil {
				return errors.Wrapf(err, errors.Unavailable, "apply migration %s to a stream's file", name)
			}
		}
		return run(ctx, tx, `pragma user_version = `+strconv.Itoa(len(logMigrationFiles)))
	})
}

// logSchemaVersion reads a stream's file's schema version in a read of its
// own.
func logSchemaVersion(ctx context.Context, d *database) (int, error) {
	return read(ctx, d, func(tx *sql.Tx) (int, error) { return logSchemaVersionOf(ctx, tx) })
}

// logSchemaVersionOf reads a stream's file's schema version on a transaction,
// which the file keeps in its user_version.
func logSchemaVersionOf(ctx context.Context, q rowQuerier) (int, error) {
	var version int
	if err := q.QueryRowContext(ctx, `pragma user_version`).Scan(&version); err != nil {
		return 0, wrap(err)
	}
	return version, nil
}

// logFromLaterBuild is the refusal of a stream's file that this build cannot
// read.
func logFromLaterBuild(version int) error {
	return errors.New(errors.Unsupported, "a stream's file is at schema version %d, and this build knows up to %d", version, len(logMigrationFiles))
}

// makePartitions sees to it that a stream's file has a row for each of the
// stream's partitions. A file made now has none: the catalog's count of the
// stream's partitions is what says which exist.
func makePartitions(ctx context.Context, d *database, partitions int32) error {
	var have int
	if err := query(ctx, d, func(tx *sql.Tx) error {
		return wrap(tx.QueryRowContext(ctx, `select count(*) from stream_partitions`).Scan(&have))
	}); err != nil {
		return err
	}
	if int32(have) >= partitions {
		return nil
	}
	return update(ctx, d, func(tx *sql.Tx) error {
		for i := int32(have); i < partitions; i++ {
			if err := run(ctx, tx, `insert or ignore into stream_partitions (partition) values (?)`, i); err != nil {
				return err
			}
		}
		return nil
	})
}
