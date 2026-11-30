package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	stderrors "errors"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
)

// loadProducer returns a producer's state on a partition as it is stored, or
// a new state for a producer the partition has not seen.
func loadProducer(ctx context.Context, tx *sql.Tx, streamID int64, partition int32, producerID int64) (*domain.ProducerState, error) {
	state := domain.NewProducerState()
	var epoch int16
	var lastSequence int32
	var recent []byte
	err := tx.QueryRowContext(ctx, `
		select epoch, last_sequence, recent
		from producers
		where stream_id = ? and partition = ? and producer_id = ?`, streamID, partition, producerID).Scan(&epoch, &lastSequence, &recent)
	switch {
	case stderrors.Is(err, sql.ErrNoRows):
		return state, nil
	case err != nil:
		return nil, wrap(err)
	}
	state.Epoch, state.LastSequence = epoch, lastSequence
	if err := json.Unmarshal(recent, &state.Recent); err != nil {
		return nil, errors.Wrapf(err, errors.Unavailable, "the remembered batches of producer %d", producerID)
	}
	return state, nil
}

// saveProducer stores a producer's state on a partition.
func saveProducer(ctx context.Context, tx *sql.Tx, streamID int64, partition int32, producerID int64, state *domain.ProducerState) error {
	recent, err := json.Marshal(state.Recent)
	if err != nil {
		return errors.Wrapf(err, errors.Unavailable, "the remembered batches of producer %d", producerID)
	}
	return run(ctx, tx, `
		insert into producers (stream_id, partition, producer_id, epoch, last_sequence, latest_offset, recent)
		values (?, ?, ?, ?, ?, ?, ?)
		on conflict (stream_id, partition, producer_id) do update set
			epoch = excluded.epoch,
			last_sequence = excluded.last_sequence,
			latest_offset = excluded.latest_offset,
			recent = excluded.recent`, streamID, partition, producerID, state.Epoch, state.LastSequence, state.LatestOffset(), recent)
}

// AllocateProducerID returns the next producer id.
func (b *Backend) AllocateProducerID(ctx context.Context) (int64, error) {
	return write(ctx, b, func(tx *sql.Tx) (int64, error) {
		if err := run(ctx, tx, `insert into producer_ids (id, next) values (1, 1) on conflict (id) do nothing`); err != nil {
			return 0, err
		}
		// The counter is advanced first, and the id it held is returned.
		var id int64
		err := tx.QueryRowContext(ctx, `update producer_ids set next = next + 1 where id = 1 returning next - 1`).Scan(&id)
		return id, wrap(err)
	})
}
