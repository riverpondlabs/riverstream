package pebble

import (
	"context"
	stderrors "errors"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// loadStream returns a stream by its name. It works on the store and on a
// snapshot.
func loadStream(r reader, name string) (domain.Stream, error) {
	v, ok, err := get(r, streamKey(name))
	if err != nil {
		return domain.Stream{}, err
	}
	if !ok {
		return domain.Stream{}, errors.New(errors.UnknownStream, "stream %q", name)
	}
	return decodeStream(v, name)
}

// configKey is where a configuration entry is.
func configKey(id domain.ID, name string) []byte {
	return append(append([]byte{configPrefix}, id[:]...), name...)
}

// watermarksKey is where a partition's watermarks are.
func watermarksKey(id domain.ID, partition int32) []byte {
	return partitionPrefix(partPrefix, id, partition)
}

// CreateStream creates a stream with its partitions and configuration.
func (b *Backend) CreateStream(ctx context.Context, ns domain.NewStream) (domain.Stream, error) {
	if ns.Partitions <= 0 {
		return domain.Stream{}, errors.New(errors.InvalidPartitionCount, "%d partitions", ns.Partitions)
	}
	// The record keeps whole milliseconds, so the time is cut to them: a
	// stream read back then has the time it was created with.
	createdAt := time.Now().UTC().Truncate(time.Millisecond)
	stream := domain.Stream{ID: domain.NewID(), Name: ns.Name, Partitions: ns.Partitions, CreatedAt: createdAt}
	err := update(ctx, b, func(tx *writes) error {
		// Writers take turns, so a stream that is not here now is not made
		// while this write is built.
		_, exists, err := get(b.db, streamKey(ns.Name))
		if err != nil {
			return err
		}
		if exists {
			return errors.New(errors.StreamExists, "stream %q", ns.Name)
		}
		tx.set(streamKey(ns.Name), encodeStream(stream))
		tx.set(streamIDKey(stream.ID), []byte(ns.Name))
		for i := int32(0); i < ns.Partitions; i++ {
			tx.set(watermarksKey(stream.ID, i), encodeWatermarks(domain.Watermarks{}))
		}
		for name, value := range ns.Config {
			tx.set(configKey(stream.ID, name), []byte(value))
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
	return update(ctx, b, func(tx *writes) error {
		stream, err := loadStream(b.db, name)
		if err != nil {
			return err
		}
		// The configuration, the watermarks, the records, the producers
		// and the index of the committed positions are all under the
		// stream's id: each range goes in one write, whatever it holds.
		for _, prefix := range []byte{configPrefix, partPrefix, batchPrefix, dataPrefix, producerPrefix, byStreamPrefix} {
			start, end := streamRange(prefix, stream.ID)
			tx.deleteRange(start, end)
		}
		// The positions themselves are kept by their groups, and are
		// found through the index.
		committed, err := committedTo(b.db, stream.ID)
		if err != nil {
			return err
		}
		for _, position := range committed {
			tx.delete(offsetKey(position.group, stream.ID, position.partition))
		}
		tx.delete(streamKey(name))
		tx.delete(streamIDKey(stream.ID))
		return nil
	})
}

// committedPosition is a committed position as the index by stream names it.
type committedPosition struct {
	group     string
	partition int32
}

// committedTo lists the positions every consumer group committed to a
// stream.
func committedTo(r reader, id domain.ID) ([]committedPosition, error) {
	start, end := streamRange(byStreamPrefix, id)
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return nil, wrap(err)
	}
	defer closeIter(iter)
	var out []committedPosition
	for iter.First(); iter.Valid(); iter.Next() {
		group, partition, ok := splitByStreamKey(iter.Key())
		if !ok {
			return nil, errors.New(errors.Unavailable, "a key in the index of the positions committed to stream %s", id)
		}
		out = append(out, committedPosition{group: group, partition: partition})
	}
	return out, wrap(iter.Error())
}

// GetStream returns a stream.
func (b *Backend) GetStream(ctx context.Context, name string) (domain.Stream, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (domain.Stream, error) {
		return loadStream(snap, name)
	})
}

// GetStreamByID returns the stream with an ID.
func (b *Backend) GetStreamByID(ctx context.Context, id domain.ID) (domain.Stream, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (domain.Stream, error) {
		name, ok, err := get(snap, streamIDKey(id))
		if err != nil {
			return domain.Stream{}, err
		}
		if !ok {
			return domain.Stream{}, errors.New(errors.UnknownStream, "stream with id %s", id)
		}
		return loadStream(snap, string(name))
	})
}

// ListStreams lists streams.
func (b *Backend) ListStreams(ctx context.Context, names []string) ([]domain.Stream, error) {
	if names == nil {
		return read(ctx, b, func(snap *pebble.Snapshot) ([]domain.Stream, error) {
			// The streams are kept by name, so they come in order of it.
			iter, err := snap.NewIter(&pebble.IterOptions{LowerBound: []byte{streamPrefix}, UpperBound: []byte{streamPrefix + 1}})
			if err != nil {
				return nil, wrap(err)
			}
			defer closeIter(iter)
			var streams []domain.Stream
			for iter.First(); iter.Valid(); iter.Next() {
				v, err := iter.ValueAndErr()
				if err != nil {
					return nil, wrap(err)
				}
				stream, err := decodeStream(v, string(iter.Key()[1:]))
				if err != nil {
					return nil, err
				}
				streams = append(streams, stream)
			}
			return streams, wrap(iter.Error())
		})
	}
	// A name asked for twice is answered once, and in the order asked.
	return read(ctx, b, func(snap *pebble.Snapshot) ([]domain.Stream, error) {
		seen := make(map[string]struct{}, len(names))
		streams := make([]domain.Stream, 0, len(names))
		for _, name := range names {
			if _, dup := seen[name]; dup {
				continue
			}
			seen[name] = struct{}{}
			stream, err := loadStream(snap, name)
			if stderrors.Is(err, errors.UnknownStream) {
				continue
			}
			if err != nil {
				return nil, err
			}
			streams = append(streams, stream)
		}
		return streams, nil
	})
}

// GetStreamConfig returns a stream's configuration.
func (b *Backend) GetStreamConfig(ctx context.Context, name string) (map[string]string, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (map[string]string, error) {
		stream, err := loadStream(snap, name)
		if err != nil {
			return nil, err
		}
		return streamConfig(snap, stream.ID)
	})
}

// AlterStreamConfig applies changes to a stream's configuration, and returns
// the configuration as it is afterwards.
func (b *Backend) AlterStreamConfig(ctx context.Context, name string, ops []domain.ConfigOp) (map[string]string, error) {
	return write(ctx, b, func(tx *writes) (map[string]string, error) {
		stream, err := loadStream(b.db, name)
		if err != nil {
			return nil, err
		}
		config, err := streamConfig(b.db, stream.ID)
		if err != nil {
			return nil, err
		}
		for _, op := range ops {
			switch op.Op {
			case domain.ConfigSet:
				tx.set(configKey(stream.ID, op.Name), []byte(op.Value))
				config[op.Name] = op.Value
			case domain.ConfigDelete:
				tx.delete(configKey(stream.ID, op.Name))
				delete(config, op.Name)
			}
		}
		return config, nil
	})
}

// streamConfig reads the configuration set on a stream.
func streamConfig(r reader, id domain.ID) (map[string]string, error) {
	start, end := streamRange(configPrefix, id)
	iter, err := r.NewIter(&pebble.IterOptions{LowerBound: start, UpperBound: end})
	if err != nil {
		return nil, wrap(err)
	}
	defer closeIter(iter)
	config := map[string]string{}
	for iter.First(); iter.Valid(); iter.Next() {
		v, err := iter.ValueAndErr()
		if err != nil {
			return nil, wrap(err)
		}
		config[string(iter.Key()[1+idLen:])] = string(v)
	}
	return config, wrap(iter.Error())
}
