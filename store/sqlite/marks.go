package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// marks is what the backend remembers of where each stream's logs are: the
// watermarks of every partition of a stream, read from its file and
// remembered for as long as nothing writes the file.
//
// Every round of fetches asks where every partition it names is, and most of
// the answers are that nothing was appended since. Asked of the files, a look
// opened the file of every stream whose file was not open, which is what
// polling more streams than the pool keeps open cost: the file was opened
// again on every look at it. Asked of what is remembered, a look opens
// nothing.
//
// What is remembered is never ahead of a file. It is read from the file, and
// every write transaction that commits to the file makes it stale, before the
// writer is told that its write is done: the next look reads the file again.
// A look that comes while a write is committing may not see the write yet, as
// it may not see one that has not committed.
type marks struct {
	mu      sync.RWMutex
	streams map[string]*streamMarks
}

func newMarks() *marks {
	return &marks{streams: make(map[string]*streamMarks)}
}

// of returns the stream's marks, and makes them the first time the stream is
// asked for.
func (m *marks) of(name string) *streamMarks {
	m.mu.RLock()
	s, ok := m.streams[name]
	m.mu.RUnlock()
	if ok {
		return s
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if s, ok = m.streams[name]; !ok {
		s = &streamMarks{}
		m.streams[name] = s
	}
	return s
}

// written notes that a write transaction committed to the stream's file: what
// is remembered of the stream is stale from now on.
func (m *marks) written(name string) {
	m.mu.RLock()
	s, ok := m.streams[name]
	m.mu.RUnlock()
	if ok {
		s.writes.Add(1)
	}
}

// forget drops what is remembered of a stream, which is deleted. Asked for
// again, the name is looked up in the catalog again, as a stream made since
// with the same name is another stream.
func (m *marks) forget(name string) {
	m.mu.Lock()
	delete(m.streams, name)
	m.mu.Unlock()
}

// streamMarks is a stream as marks remembers it.
type streamMarks struct {
	// id and partitions are what the catalog says of the stream, read the
	// first time its file is. A stream has at least one partition.
	id         domain.ID
	partitions int32

	// mu is taken to read the stream's file, so that the looks which find
	// nothing remembered, or what a write made stale, read it once.
	mu sync.Mutex
	// writes is how many write transactions have committed to the stream's
	// file since the backend opened.
	writes atomic.Int64
	// rows is what the file said of each partition when it was last read.
	rows atomic.Pointer[streamRows]
}

// streamRows is what a stream's file said of its partitions when it was read.
type streamRows struct {
	// at is how many writes had committed to the file by the time its rows
	// were read. A write counted since makes them stale.
	at int64
	// partitions are the partitions' watermarks in order. One whose file had
	// no row for the partition holds false in there.
	partitions []markRow
}

// markRow is a partition's watermarks as its file held them.
type markRow struct {
	watermarks domain.Watermarks
	there      bool
}

// of is a partition's watermarks, and what is wrong with the partition when
// it is none of the stream's.
func (r *streamRows) of(ref domain.PartitionRef) (domain.Watermarks, error) {
	if ref.Partition < 0 || ref.Partition >= int32(len(r.partitions)) {
		return domain.Watermarks{}, errors.New(errors.UnknownPartition, "partition %d of stream %q", ref.Partition, ref.Stream)
	}
	row := r.partitions[ref.Partition]
	if !row.there {
		// The stream has the partition, and its file has no row for it.
		return domain.Watermarks{}, errors.New(errors.UnknownPartition, "partition %d of stream %q", ref.Partition, ref.Stream)
	}
	return row.watermarks, nil
}

// remembered is a stream's rows as its file holds them: what is remembered
// of the stream while no write has made it stale, and otherwise what is read
// from its file now.
func (b *Backend) remembered(ctx context.Context, s *streamMarks, name string) (*streamRows, error) {
	if rows := s.remembered(); rows != nil {
		return rows, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if rows := s.remembered(); rows != nil {
		return rows, nil
	}
	return b.readMarks(ctx, s, name)
}

// remembered is the stream's rows as long as no write has made them stale,
// and nil when they are to be read again. The count of writes is read before
// the rows, so that rows read since are taken for what they are: what the
// file held after that many writes, or more.
func (s *streamMarks) remembered() *streamRows {
	writes := s.writes.Load()
	rows := s.rows.Load()
	if rows == nil || rows.at < writes {
		return nil
	}
	return rows
}

// readMarks reads a stream's rows from its file and remembers them. The
// stream is found in the catalog the first time, so that a name that is no
// stream's fails as a call on its log does; its file is held for the read
// alone. The rows are remembered with the count of writes as the file was
// read, taken once the file is open and made: a write that commits from then
// on is counted after them, and makes them stale.
func (b *Backend) readMarks(ctx context.Context, s *streamMarks, name string) (*streamRows, error) {
	if s.partitions == 0 {
		found, err := b.streamsOf(ctx, []string{name})
		if err != nil {
			return nil, err
		}
		catalogued, ok := found[name]
		if !ok {
			return nil, errors.New(errors.UnknownStream, "stream %q", name)
		}
		s.id, s.partitions = catalogued.id, catalogued.partitions
	}
	db, done, err := b.logs.hold(ctx, stream{id: s.id, name: name, partitions: s.partitions}, false)
	if err != nil {
		return nil, err
	}
	defer done()
	writes := s.writes.Load()
	rows := make([]markRow, s.partitions)
	err = query(ctx, db, func(tx *sql.Tx) error {
		for start := int32(0); start < s.partitions; start += 400 {
			end := min(start+400, s.partitions)
			args := make([]any, 0, end-start)
			var wanted strings.Builder
			for p := start; p < end; p++ {
				if p > start {
					wanted.WriteString(",")
				}
				wanted.WriteString("?")
				args = append(args, p)
			}
			found, qerr := tx.QueryContext(ctx, `select partition, log_start_offset, log_end_offset, size_bytes
				from stream_partitions where partition in (`+wanted.String()+`)`, args...)
			if qerr != nil {
				return wrap(qerr)
			}
			for found.Next() {
				var number int32
				var w domain.Watermarks
				if scanErr := found.Scan(&number, &w.LogStartOffset, &w.LogEndOffset, &w.SizeBytes); scanErr != nil {
					_ = found.Close()
					return wrap(scanErr)
				}
				rows[number] = markRow{watermarks: w, there: true}
			}
			if foundErr := found.Err(); foundErr != nil {
				_ = found.Close()
				return wrap(foundErr)
			}
			_ = found.Close()
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	kept := &streamRows{at: writes, partitions: rows}
	s.rows.Store(kept)
	return kept, nil
}

// watermarksOf returns the watermarks of each partition named, in the order
// named, from what the backend remembers of their streams. A partition that
// is not there has its error in its place, and the others are still told of;
// a failure to read a stream's file fails the whole call. It is what
// Watermarks and WatermarksMany answer with.
func (b *Backend) watermarksOf(ctx context.Context, refs []domain.PartitionRef) ([]domain.PartitionWatermark, error) {
	out := make([]domain.PartitionWatermark, len(refs))
	// Each stream is looked at once, however many of its partitions are
	// asked for.
	type looked struct {
		rows *streamRows
		err  error
	}
	streams := make(map[string]looked)
	for i, ref := range refs {
		out[i].Ref = ref
		l, ok := streams[ref.Stream]
		if !ok {
			l.rows, l.err = b.remembered(ctx, b.marks.of(ref.Stream), ref.Stream)
			if l.err != nil && !stderrors.Is(l.err, errors.UnknownStream) {
				return nil, l.err
			}
			streams[ref.Stream] = l
		}
		if l.err != nil {
			out[i].Err = l.err
			continue
		}
		out[i].Watermarks, out[i].Err = l.rows.of(ref)
	}
	return out, nil
}
