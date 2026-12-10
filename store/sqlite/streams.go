package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"
	"strings"
	"time"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// streamOf finds a stream, from what is remembered of it when it has been
// asked for before and from the catalog the first time. A stream's id and
// count of partitions do not change while it exists, and what is remembered
// is forgotten when it is deleted, so a call on a log looks the stream up in
// the catalog once rather than on every call.
func (b *Backend) streamOf(ctx context.Context, name string) (stream, error) {
	s := b.marks.of(name)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := b.resolveStream(ctx, s, name); err != nil {
		return stream{}, err
	}
	return stream{id: s.id, name: name, partitions: s.partitions}, nil
}

// resolveStream has the catalog's id and count of partitions for a stream
// that is asked for the first time. It is called with the stream's marks
// locked, so that the looks which find nothing remembered read the catalog
// once.
func (b *Backend) resolveStream(ctx context.Context, s *streamMarks, name string) error {
	if s.partitions != 0 {
		return nil
	}
	found, err := b.streamsOf(ctx, []string{name})
	if err != nil {
		return err
	}
	catalogued, ok := found[name]
	if !ok {
		// A name that is no stream's is not remembered: clients may ask for
		// any name, and remembering each would be what they asked for held
		// for as long as the backend lives.
		b.marks.forget(name)
		return errors.New(errors.UnknownStream, "stream %q", name)
	}
	s.id, s.partitions = catalogued.id, catalogued.partitions
	return nil
}

// streamsOf finds the streams named in the catalog in one read, each once. A
// name that is no stream's is left out.
func (b *Backend) streamsOf(ctx context.Context, names []string) (map[string]stream, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) (map[string]stream, error) {
		found := make(map[string]stream, len(names))
		for start := 0; start < len(names); start += 400 {
			end := min(start+400, len(names))
			args := make([]any, 0, end-start)
			for _, name := range names[start:end] {
				args = append(args, name)
			}
			rows, err := tx.QueryContext(ctx, `select name, id, partitions from streams where name in (`+placeholders(len(args))+`)`, args...)
			if err != nil {
				return nil, wrap(err)
			}
			for rows.Next() {
				var s stream
				var raw []byte
				if scanErr := rows.Scan(&s.name, &raw, &s.partitions); scanErr != nil {
					_ = rows.Close()
					return nil, wrap(scanErr)
				}
				if s.id, err = idOf(raw, s.name); err != nil {
					_ = rows.Close()
					return nil, err
				}
				found[s.name] = s
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return nil, wrap(err)
			}
			_ = rows.Close()
		}
		return found, nil
	})
}

// streamIDs are the ids of every stream in the catalog.
func (b *Backend) streamIDs(ctx context.Context) (map[domain.ID]struct{}, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) (map[domain.ID]struct{}, error) {
		rows, err := tx.QueryContext(ctx, `select id from streams`)
		if err != nil {
			return nil, wrap(err)
		}
		defer closeRows(rows)
		ids := map[domain.ID]struct{}{}
		for rows.Next() {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				return nil, wrap(err)
			}
			id, err := idOf(raw, "")
			if err != nil {
				return nil, err
			}
			ids[id] = struct{}{}
		}
		return ids, wrap(rows.Err())
	})
}

// allStreams returns every stream in the catalog, for a walk over the
// streams' files.
func (b *Backend) allStreams(ctx context.Context) ([]stream, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) ([]stream, error) {
		rows, err := tx.QueryContext(ctx, `select name, id, partitions from streams order by name`)
		if err != nil {
			return nil, wrap(err)
		}
		defer closeRows(rows)
		var streams []stream
		for rows.Next() {
			var s stream
			var raw []byte
			if scanErr := rows.Scan(&s.name, &raw, &s.partitions); scanErr != nil {
				return nil, wrap(scanErr)
			}
			if s.id, err = idOf(raw, s.name); err != nil {
				return nil, err
			}
			streams = append(streams, s)
		}
		return streams, wrap(rows.Err())
	})
}

// sweep removes the files of streams that are no more. A file that cannot be
// removed now is left for the next open.
func (b *Backend) sweep(ctx context.Context) error {
	return b.logs.sweep(func() (map[domain.ID]struct{}, error) { return b.streamIDs(ctx) })
}

// log gives a call the file of a stream's partition to work on, and what the
// call defers to when it is done with it. A call that keeps the file leaves
// it open for the next one; any other has it closed once nobody holds it,
// unless a call that keeps it came meanwhile.
func (b *Backend) log(ctx context.Context, ref domain.PartitionRef, keep bool) (*database, func(), error) {
	s, err := b.streamOf(ctx, ref.Stream)
	if err != nil {
		return nil, nil, err
	}
	if ref.Partition < 0 || ref.Partition >= s.partitions {
		return nil, nil, errors.New(errors.UnknownPartition, "partition %d of stream %q", ref.Partition, ref.Stream)
	}
	return b.logs.hold(ctx, s, keep)
}

// idOf reads a stream's id as the catalog stores it. The name is for the
// error, and may be left out.
func idOf(raw []byte, name string) (domain.ID, error) {
	var id domain.ID
	if len(raw) != len(id) {
		if name == "" {
			return id, errors.New(errors.Unavailable, "a stream has an ID of %d bytes, not %d", len(raw), len(id))
		}
		return id, errors.New(errors.Unavailable, "stream %q has an ID of %d bytes, not %d", name, len(raw), len(id))
	}
	copy(id[:], raw)
	return id, nil
}

// rowQuerier is what a lookup needs from a transaction or a pool.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// streamID finds a stream's "seq", or reports that there is no such stream.
func streamID(ctx context.Context, q rowQuerier, name string) (int64, error) {
	var seq int64
	err := q.QueryRowContext(ctx, `select seq from streams where name = ?`, name).Scan(&seq)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return 0, errors.New(errors.UnknownStream, "stream %q", name)
	case err != nil:
		return 0, wrap(err)
	}
	return seq, nil
}

const streamColumns = `id, name, partitions, created_at`

// scanStream reads a stream from a row. A row with nothing in it fails with
// errors.UnknownStream, without saying which stream.
func scanStream(row interface{ Scan(dest ...any) error }) (domain.Stream, error) {
	var raw []byte
	var name string
	var partitions int32
	var createdAt int64
	err := row.Scan(&raw, &name, &partitions, &createdAt)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return domain.Stream{}, errors.Bare(errors.UnknownStream)
	case err != nil:
		return domain.Stream{}, wrap(err)
	}
	id, err := idOf(raw, name)
	if err != nil {
		return domain.Stream{}, err
	}
	return domain.Stream{ID: id, Name: name, Partitions: partitions, CreatedAt: time.UnixMilli(createdAt).UTC()}, nil
}

// CreateStream creates a stream. Its partitions' rows are in the stream's own
// file, which is made with them the first time the stream's log is worked on.
func (b *Backend) CreateStream(ctx context.Context, ns domain.NewStream) (domain.Stream, error) {
	if ns.Partitions <= 0 {
		return domain.Stream{}, errors.New(errors.InvalidPartitionCount, "%d partitions", ns.Partitions)
	}
	// The column keeps whole milliseconds, so the time is cut to them: a
	// stream read back then has the time it was created with.
	createdAt := time.Now().UTC().Truncate(time.Millisecond)
	stream := domain.Stream{ID: domain.NewID(), Name: ns.Name, Partitions: ns.Partitions, CreatedAt: createdAt}

	err := update(ctx, b.catalog, func(tx *sql.Tx) error {
		// A stream of the same name is left alone, and the insert
		// changes nothing.
		inserted, err := tx.ExecContext(ctx, `
			insert into streams (id, name, partitions, created_at)
			values (?, ?, ?, ?)
			on conflict (name) do nothing`, stream.ID[:], ns.Name, ns.Partitions, createdAt.UnixMilli())
		if err != nil {
			return wrap(err)
		}
		n, err := inserted.RowsAffected()
		if err != nil {
			return wrap(err)
		}
		if n == 0 {
			return errors.New(errors.StreamExists, "stream %q", ns.Name)
		}
		// The transaction holds the write lock, so this is the row
		// just inserted.
		seq, err := streamID(ctx, tx, ns.Name)
		if err != nil {
			return err
		}
		for name, value := range ns.Config {
			if err := run(ctx, tx, `insert into stream_configs (stream_id, name, value) values (?, ?, ?)`, seq, name, value); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return domain.Stream{}, err
	}
	return stream, nil
}

// DeleteStream removes a stream with everything kept for it.
//
// The catalog's row goes first, in one transaction with the stream's
// configuration and the positions every group committed to its partitions:
// from then on the stream is no one's. Its file is closed and removed then,
// as soon as no call holds it, which gives the room it took back to the disk
// at once. A call in flight on the file finishes on it, and what it wrote
// goes with the file. One that cannot be removed, as Windows holds a file
// that is open elsewhere, is left for the next open to sweep.
func (b *Backend) DeleteStream(ctx context.Context, name string) error {
	id, err := write(ctx, b.catalog, func(tx *sql.Tx) (domain.ID, error) {
		var raw []byte
		var seq int64
		err := tx.QueryRowContext(ctx, `select seq, id from streams where name = ?`, name).Scan(&seq, &raw)
		switch {
		case stderrors.Is(err, sql.ErrNoRows):
			return domain.ID{}, errors.New(errors.UnknownStream, "stream %q", name)
		case err != nil:
			return domain.ID{}, wrap(err)
		}
		id, err := idOf(raw, name)
		if err != nil {
			return domain.ID{}, err
		}
		// The configurations and the committed positions go with the
		// row, by cascade.
		if _, err := tx.ExecContext(ctx, `delete from streams where seq = ?`, seq); err != nil {
			return domain.ID{}, wrap(err)
		}
		return id, nil
	})
	if err != nil {
		return err
	}
	// Only now, with the stream no one's in the catalog, is its file done
	// away with: the other way about, a process that ended between the two
	// would leave a stream whose log is gone.
	b.logs.forget(id)
	// What was remembered of where its logs are goes with it: the name is
	// looked up in the catalog again if it is asked for again.
	b.marks.forget(name)
	return nil
}

// GetStream returns a stream.
func (b *Backend) GetStream(ctx context.Context, name string) (domain.Stream, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) (domain.Stream, error) {
		stream, err := scanStream(tx.QueryRowContext(ctx, `select `+streamColumns+` from streams where name = ?`, name))
		if stderrors.Is(err, errors.UnknownStream) {
			return domain.Stream{}, errors.New(errors.UnknownStream, "stream %q", name)
		}
		return stream, err
	})
}

// GetStreamByID returns the stream with an ID.
func (b *Backend) GetStreamByID(ctx context.Context, id domain.ID) (domain.Stream, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) (domain.Stream, error) {
		stream, err := scanStream(tx.QueryRowContext(ctx, `select `+streamColumns+` from streams where id = ?`, id[:]))
		if stderrors.Is(err, errors.UnknownStream) {
			return domain.Stream{}, errors.New(errors.UnknownStream, "stream with id %s", id)
		}
		return stream, err
	})
}

// ListStreams lists streams.
func (b *Backend) ListStreams(ctx context.Context, names []string) ([]domain.Stream, error) {
	if names == nil {
		return read(ctx, b.catalog, func(tx *sql.Tx) ([]domain.Stream, error) {
			rows, err := tx.QueryContext(ctx, `select `+streamColumns+` from streams order by name`)
			if err != nil {
				return nil, wrap(err)
			}
			defer closeRows(rows)
			var streams []domain.Stream
			for rows.Next() {
				stream, err := scanStream(rows)
				if err != nil {
					return nil, err
				}
				streams = append(streams, stream)
			}
			return streams, wrap(rows.Err())
		})
	}
	// A name asked for twice is answered once, and in the order asked. The
	// names go in one query at a time, rather than one query a name.
	return read(ctx, b.catalog, func(tx *sql.Tx) ([]domain.Stream, error) {
		seen := make(map[string]struct{}, len(names))
		wanted := make([]string, 0, len(names))
		for _, name := range names {
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			wanted = append(wanted, name)
		}
		found := make(map[string]domain.Stream, len(wanted))
		for start := 0; start < len(wanted); start += 500 {
			end := min(start+500, len(wanted))
			args := make([]any, 0, end-start)
			for _, name := range wanted[start:end] {
				args = append(args, name)
			}
			rows, err := tx.QueryContext(ctx, `select `+streamColumns+` from streams where name in (`+placeholders(len(args))+`)`, args...)
			if err != nil {
				return nil, wrap(err)
			}
			for rows.Next() {
				stream, err := scanStream(rows)
				if err != nil {
					_ = rows.Close()
					return nil, err
				}
				found[stream.Name] = stream
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				return nil, wrap(err)
			}
			_ = rows.Close()
		}
		streams := make([]domain.Stream, 0, len(found))
		for _, name := range wanted {
			if stream, ok := found[name]; ok {
				streams = append(streams, stream)
			}
		}
		return streams, nil
	})
}

// placeholders is n question marks, separated by commas.
func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

// streamConfig reads the configuration set on a stream, in a transaction.
func streamConfig(ctx context.Context, tx *sql.Tx, id int64) (map[string]string, error) {
	rows, err := tx.QueryContext(ctx, `select name, value from stream_configs where stream_id = ? order by name`, id)
	if err != nil {
		return nil, wrap(err)
	}
	defer closeRows(rows)
	config := map[string]string{}
	for rows.Next() {
		var name, value string
		if err := rows.Scan(&name, &value); err != nil {
			return nil, wrap(err)
		}
		config[name] = value
	}
	return config, wrap(rows.Err())
}

// GetStreamConfig returns a stream's configuration.
func (b *Backend) GetStreamConfig(ctx context.Context, name string) (map[string]string, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) (map[string]string, error) {
		id, err := streamID(ctx, tx, name)
		if err != nil {
			return nil, err
		}
		return streamConfig(ctx, tx, id)
	})
}

// AlterStreamConfig applies changes to a stream's configuration, and returns
// the configuration as it is afterwards.
func (b *Backend) AlterStreamConfig(ctx context.Context, name string, ops []domain.ConfigOp) (map[string]string, error) {
	return write(ctx, b.catalog, func(tx *sql.Tx) (map[string]string, error) {
		id, err := streamID(ctx, tx, name)
		if err != nil {
			return nil, err
		}
		for _, op := range ops {
			switch op.Op {
			case domain.ConfigSet:
				err = run(ctx, tx, `
					insert into stream_configs (stream_id, name, value) values (?, ?, ?)
					on conflict (stream_id, name) do update set value = excluded.value`, id, op.Name, op.Value)
			case domain.ConfigDelete:
				err = run(ctx, tx, `delete from stream_configs where stream_id = ? and name = ?`, id, op.Name)
			}
			if err != nil {
				return nil, err
			}
		}
		return streamConfig(ctx, tx, id)
	})
}
