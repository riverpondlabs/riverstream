package storetest

import (
	"context"
	stderrors "errors"
	"slices"
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/record"
	"github.com/riverpondlabs/riverstream/store"
)

func testStreams(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()

	t.Run("CreateGetAndList", func(t *testing.T) {
		s := open(t)
		created := create(ctx, t, s, "orders", map[string]string{"retention.ms": "60000"})
		if created.ID.IsZero() {
			t.Error("the stream has no ID")
		}
		if created.Name != "orders" || created.Partitions != 3 {
			t.Errorf("CreateStream returned %q with %d partitions, want \"orders\" with 3", created.Name, created.Partitions)
		}
		if created.CreatedAt.IsZero() {
			t.Error("the stream has no creation time")
		}
		other := create(ctx, t, s, "clicks", nil)
		if other.ID == created.ID {
			t.Error("two streams share an ID")
		}

		for name, lookup := range map[string]func() (domain.Stream, error){
			"by name": func() (domain.Stream, error) { return s.GetStream(ctx, "orders") },
			"by ID":   func() (domain.Stream, error) { return s.GetStreamByID(ctx, created.ID) },
		} {
			got, err := lookup()
			wantNoError(t, err)
			if got != created {
				t.Errorf("GetStream %s returned %+v, want %+v", name, got, created)
			}
		}

		names := func(streams []domain.Stream) []string {
			out := make([]string, len(streams))
			for i, stream := range streams {
				out[i] = stream.Name
			}
			return out
		}
		all, err := s.ListStreams(ctx, nil)
		wantNoError(t, err)
		if got := names(all); !slices.Equal(got, []string{"clicks", "orders"}) && !slices.Equal(got, []string{"orders", "clicks"}) {
			t.Errorf("ListStreams of all = %v, want clicks and orders", got)
		}
		some, err := s.ListStreams(ctx, []string{"orders", "missing", "clicks", "orders"})
		wantNoError(t, err)
		if got, want := names(some), []string{"orders", "clicks"}; !slices.Equal(got, want) {
			t.Errorf("ListStreams of some = %v, want %v, in the order asked for and without the missing one", got, want)
		}
		none, err := s.ListStreams(ctx, []string{})
		wantNoError(t, err)
		if len(none) != 0 {
			t.Errorf("ListStreams of none returned %v", names(none))
		}
	})

	t.Run("CreateTwice", func(t *testing.T) {
		s := open(t)
		first := create(ctx, t, s, "orders", nil)
		_, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: 1})
		wantCode(t, err, errors.StreamExists)

		got, err := s.GetStream(ctx, "orders")
		wantNoError(t, err)
		if got != first {
			t.Error("the failed create changed the stream")
		}
	})

	t.Run("InvalidPartitionCount", func(t *testing.T) {
		s := open(t)
		for _, partitions := range []int32{0, -1} {
			_, err := s.CreateStream(ctx, domain.NewStream{Name: "orders", Partitions: partitions})
			wantCode(t, err, errors.InvalidPartitionCount)
		}
		if _, err := s.GetStream(ctx, "orders"); !stderrors.Is(err, errors.UnknownStream) {
			t.Errorf("a stream with an invalid partition count exists: %v", err)
		}
	})

	t.Run("UnknownStream", func(t *testing.T) {
		s := open(t)
		calls := []struct {
			name string
			call func() error
		}{
			{"GetStream", func() error { _, err := s.GetStream(ctx, "orders"); return err }},
			{"GetStreamByID", func() error { _, err := s.GetStreamByID(ctx, domain.NewID()); return err }},
			{"DeleteStream", func() error { return s.DeleteStream(ctx, "orders") }},
			{"GetStreamConfig", func() error { _, err := s.GetStreamConfig(ctx, "orders"); return err }},
			{"AlterStreamConfig", func() error {
				_, err := s.AlterStreamConfig(ctx, "orders", nil)
				return err
			}},
		}
		for _, c := range calls {
			t.Run(c.name, func(t *testing.T) { wantCode(t, c.call(), errors.UnknownStream) })
		}
	})

	t.Run("Config", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", map[string]string{"retention.ms": "60000", "cleanup.policy": "compact"})
		create(ctx, t, s, "plain", nil)

		got, err := s.GetStreamConfig(ctx, "orders")
		wantNoError(t, err)
		want := map[string]string{"retention.ms": "60000", "cleanup.policy": "compact"}
		if !mapsEqual(got, want) {
			t.Errorf("GetStreamConfig = %v, want %v", got, want)
		}
		// A returned configuration is a copy.
		got["retention.ms"] = "1"
		again, err := s.GetStreamConfig(ctx, "orders")
		wantNoError(t, err)
		if again["retention.ms"] != "60000" {
			t.Error("changing the returned configuration changed the stream's")
		}

		plain, err := s.GetStreamConfig(ctx, "plain")
		wantNoError(t, err)
		if len(plain) != 0 {
			t.Errorf("a stream created without configuration has %v", plain)
		}

		after, err := s.AlterStreamConfig(ctx, "orders", []domain.ConfigOp{
			{Name: "retention.ms", Op: domain.ConfigSet, Value: "30000"},
			{Name: "cleanup.policy", Op: domain.ConfigDelete},
			{Name: "retention.bytes", Op: domain.ConfigSet, Value: "1024"},
		})
		wantNoError(t, err)
		want = map[string]string{"retention.ms": "30000", "retention.bytes": "1024"}
		if !mapsEqual(after, want) {
			t.Errorf("AlterStreamConfig returned %v, want %v", after, want)
		}
		stored, err := s.GetStreamConfig(ctx, "orders")
		wantNoError(t, err)
		if !mapsEqual(stored, want) {
			t.Errorf("GetStreamConfig after the change = %v, want %v", stored, want)
		}

		// Deleting an entry that is not set is not an error.
		_, err = s.AlterStreamConfig(ctx, "orders", []domain.ConfigOp{{Name: "nothing", Op: domain.ConfigDelete}})
		wantNoError(t, err)
	})

	t.Run("Delete", func(t *testing.T) {
		s := open(t)
		create(ctx, t, s, "orders", nil)
		create(ctx, t, s, "clicks", nil)
		wantNoError(t, s.DeleteStream(ctx, "orders"))

		_, err := s.GetStream(ctx, "orders")
		wantCode(t, err, errors.UnknownStream)
		wantCode(t, s.DeleteStream(ctx, "orders"), errors.UnknownStream)
		left, err := s.ListStreams(ctx, nil)
		wantNoError(t, err)
		if len(left) != 1 || left[0].Name != "clicks" {
			t.Errorf("after the delete the streams are %v, want only clicks", left)
		}
	})

	t.Run("Recreate", func(t *testing.T) {
		s := open(t)
		first := create(ctx, t, s, "orders", nil)
		mustAppend(ctx, t, s, domain.PartitionRef{Stream: "orders", Partition: 0}, batch(t, 1, 1))
		wantNoError(t, s.DeleteStream(ctx, "orders"))

		second := create(ctx, t, s, "orders", nil)
		if second.ID == first.ID {
			t.Error("the recreated stream has the deleted stream's ID")
		}
		_, err := s.GetStreamByID(ctx, first.ID)
		wantCode(t, err, errors.UnknownStream)

		data := read(ctx, t, s, domain.PartitionRef{Stream: "orders", Partition: 0}, 0)
		if len(data.Batches) != 0 || data.LogEndOffset != 0 {
			t.Errorf("the recreated stream kept the deleted stream's records: %d batches, log end %d", len(data.Batches), data.LogEndOffset)
		}
		// Nor its idempotent producer state: the producer starts over.
		ref := domain.PartitionRef{Stream: "orders", Partition: 0}
		mustAppend(ctx, t, s, ref, idempotent(t, 7, 0, 0, 1))
		wantNoError(t, s.DeleteStream(ctx, "orders"))
		create(ctx, t, s, "orders", nil)
		checkAppend(t, mustAppend(ctx, t, s, ref, idempotent(t, 7, 0, 0, 1)), appendResult{base: 0, logEnd: 1})
	})
}

// mapsEqual reports whether two configurations have the same entries.
func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// firstValue returns the value of a batch's first record.
func firstValue(t *testing.T, b *record.Batch) []byte {
	t.Helper()
	records, err := b.Records()
	wantNoError(t, err)
	if len(records) == 0 {
		t.Fatal("the batch has no records")
	}
	return records[0].Value
}
