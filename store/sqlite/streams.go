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

// partitionRow is a partition of a stream as the tables describe it.
type partitionRow struct {
	// streamID is the stream's "seq", which the other tables key on.
	streamID int64
	domain.Watermarks
}

// rowQuerier is what a transaction and a pool have in common for a query that
// returns one row.
type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// partition finds a partition. It works on a transaction or on a pool.
func partition(ctx context.Context, q rowQuerier, ref domain.PartitionRef) (partitionRow, error) {
	var row partitionRow
	var streamID, start, end, size sql.NullInt64
	err := q.QueryRowContext(ctx, `
		select s.seq, p.log_start_offset, p.log_end_offset, p.size_bytes
		from streams s
		left join stream_partitions p on p.stream_id = s.seq and p.partition = ?
		where s.name = ?`, ref.Partition, ref.Stream).Scan(&streamID, &start, &end, &size)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return row, errors.New(errors.UnknownStream, "stream %q", ref.Stream)
	case err != nil:
		return row, wrap(err)
	case !start.Valid:
		return row, errors.New(errors.UnknownPartition, "partition %d of stream %q", ref.Partition, ref.Stream)
	}
	return partitionRow{
		streamID:   streamID.Int64,
		Watermarks: domain.Watermarks{LogStartOffset: start.Int64, LogEndOffset: end.Int64, SizeBytes: size.Int64},
	}, nil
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
	var id []byte
	var name string
	var partitions int32
	var createdAt int64
	err := row.Scan(&id, &name, &partitions, &createdAt)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return domain.Stream{}, errors.Bare(errors.UnknownStream)
	case err != nil:
		return domain.Stream{}, wrap(err)
	case len(id) != len(domain.ID{}):
		return domain.Stream{}, errors.New(errors.Unavailable, "stream %q has an ID of %d bytes, not %d", name, len(id), len(domain.ID{}))
	}
	stream := domain.Stream{Name: name, Partitions: partitions, CreatedAt: time.UnixMilli(createdAt).UTC()}
	copy(stream.ID[:], id)
	return stream, nil
}

// CreateStream creates a stream.
func (b *Backend) CreateStream(ctx context.Context, ns domain.NewStream) (domain.Stream, error) {
	if ns.Partitions <= 0 {
		return domain.Stream{}, errors.New(errors.InvalidPartitionCount, "%d partitions", ns.Partitions)
	}
	// The column keeps whole milliseconds, so the time is cut to them: a
	// stream read back then has the time it was created with.
	createdAt := time.Now().UTC().Truncate(time.Millisecond)
	stream := domain.Stream{ID: domain.NewID(), Name: ns.Name, Partitions: ns.Partitions, CreatedAt: createdAt}

	err := update(ctx, b, func(tx *sql.Tx) error {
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
		for i := int32(0); i < ns.Partitions; i++ {
			if err := run(ctx, tx, `insert into stream_partitions (stream_id, partition) values (?, ?)`, seq, i); err != nil {
				return err
			}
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
func (b *Backend) DeleteStream(ctx context.Context, name string) error {
	return update(ctx, b, func(tx *sql.Tx) error {
		return exec(ctx, tx, errors.New(errors.UnknownStream, "stream %q", name), `delete from streams where name = ?`, name)
	})
}

// GetStream returns a stream.
func (b *Backend) GetStream(ctx context.Context, name string) (domain.Stream, error) {
	return read(ctx, b, func(tx *sql.Tx) (domain.Stream, error) {
		stream, err := scanStream(tx.QueryRowContext(ctx, `select `+streamColumns+` from streams where name = ?`, name))
		if stderrors.Is(err, errors.UnknownStream) {
			return domain.Stream{}, errors.New(errors.UnknownStream, "stream %q", name)
		}
		return stream, err
	})
}

// GetStreamByID returns the stream with an ID.
func (b *Backend) GetStreamByID(ctx context.Context, id domain.ID) (domain.Stream, error) {
	return read(ctx, b, func(tx *sql.Tx) (domain.Stream, error) {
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
		return read(ctx, b, func(tx *sql.Tx) ([]domain.Stream, error) {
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
	return read(ctx, b, func(tx *sql.Tx) ([]domain.Stream, error) {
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
	return read(ctx, b, func(tx *sql.Tx) (map[string]string, error) {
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
	return write(ctx, b, func(tx *sql.Tx) (map[string]string, error) {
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
