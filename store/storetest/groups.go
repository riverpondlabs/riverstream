package storetest

import (
	"bytes"
	"context"
	stderrors "errors"
	"slices"
	"strings"
	"testing"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

func testGroups(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()

	t.Run("CreateReadUpdate", func(t *testing.T) {
		s := open(t)
		_, err := s.GetGroup(ctx, "workers")
		wantCode(t, err, errors.UnknownGroup)

		created, err := s.PutGroup(ctx, store.GroupRecord{Name: "workers", ProtocolType: "consumer", State: "Empty", Detail: []byte(`{}`)}, 0)
		wantNoError(t, err)
		if created.Version != 1 {
			t.Errorf("a new group has version %d, want 1", created.Version)
		}

		got, err := s.GetGroup(ctx, "workers")
		wantNoError(t, err)
		if got.Name != "workers" || got.ProtocolType != "consumer" || got.State != "Empty" || got.Version != 1 || !bytes.Equal(got.Detail, []byte(`{}`)) {
			t.Errorf("GetGroup returned %+v", got)
		}

		updated, err := s.PutGroup(ctx, store.GroupRecord{Name: "workers", ProtocolType: "consumer", State: "Stable", Detail: []byte(`{"generation":1}`)}, 1)
		wantNoError(t, err)
		if updated.Version != 2 {
			t.Errorf("an updated group has version %d, want 2", updated.Version)
		}
		got, err = s.GetGroup(ctx, "workers")
		wantNoError(t, err)
		if got.State != "Stable" || got.Version != 2 || !bytes.Equal(got.Detail, []byte(`{"generation":1}`)) {
			t.Errorf("GetGroup after the update returned %+v", got)
		}

		// A write over a version that is no longer stored is refused,
		// and says what is stored.
		_, err = s.PutGroup(ctx, store.GroupRecord{Name: "workers", State: "Empty"}, 1)
		wantCode(t, err, errors.Conflict)
		var conflict *store.ConflictError
		if !stderrors.As(err, &conflict) {
			t.Fatalf("err = %T, want a *store.ConflictError", err)
		}
		if conflict.Current.Version != 2 || conflict.Current.State != "Stable" {
			t.Errorf("the conflict carries %+v, want the stored record at version 2 in state Stable", conflict.Current)
		}

		// So is creating a group that exists.
		_, err = s.PutGroup(ctx, store.GroupRecord{Name: "workers", State: "Empty"}, 0)
		wantCode(t, err, errors.Conflict)

		// The refusals changed nothing.
		got, err = s.GetGroup(ctx, "workers")
		wantNoError(t, err)
		if got.Version != 2 || got.State != "Stable" {
			t.Errorf("a refused write changed the group to %+v", got)
		}
	})

	t.Run("Delete", func(t *testing.T) {
		s := open(t)
		_, err := s.PutGroup(ctx, store.GroupRecord{Name: "workers", State: "Empty"}, 0)
		wantNoError(t, err)
		wantNoError(t, s.DeleteGroup(ctx, "workers"))

		_, err = s.GetGroup(ctx, "workers")
		wantCode(t, err, errors.UnknownGroup)
		wantCode(t, s.DeleteGroup(ctx, "workers"), errors.UnknownGroup)

		// The name is free again.
		created, err := s.PutGroup(ctx, store.GroupRecord{Name: "workers", State: "Empty"}, 0)
		wantNoError(t, err)
		if created.Version != 1 {
			t.Errorf("a recreated group has version %d, want 1", created.Version)
		}
	})

	t.Run("List", func(t *testing.T) {
		s := open(t)
		for _, name := range []string{"a", "b", "c"} {
			_, err := s.PutGroup(ctx, store.GroupRecord{Name: name, ProtocolType: "consumer", State: "Stable"}, 0)
			wantNoError(t, err)
		}
		wantNoError(t, s.DeleteGroup(ctx, "b"))

		groups, err := s.ListGroups(ctx)
		wantNoError(t, err)
		want := []store.GroupSummary{
			{Name: "a", ProtocolType: "consumer", State: "Stable"},
			{Name: "c", ProtocolType: "consumer", State: "Stable"},
		}
		slices.SortFunc(groups, func(a, b store.GroupSummary) int { return strings.Compare(a.Name, b.Name) })
		if !slices.Equal(groups, want) {
			t.Errorf("ListGroups = %+v, want %+v", groups, want)
		}
	})

	t.Run("DetailIsOpaqueAndCopied", func(t *testing.T) {
		s := open(t)
		detail := []byte{0, 0xff, 'a', 0, '\n'}
		_, err := s.PutGroup(ctx, store.GroupRecord{Name: "workers", State: "Empty", Detail: detail}, 0)
		wantNoError(t, err)

		// Changing the slice afterwards changes nothing in the store.
		detail[2] = 'b'
		got, err := s.GetGroup(ctx, "workers")
		wantNoError(t, err)
		if want := []byte{0, 0xff, 'a', 0, '\n'}; !bytes.Equal(got.Detail, want) {
			t.Errorf("the stored detail is %v, want %v", got.Detail, want)
		}

		// Nor does changing what GetGroup returned.
		got.Detail[0] = 1
		again, err := s.GetGroup(ctx, "workers")
		wantNoError(t, err)
		if again.Detail[0] != 0 {
			t.Error("changing the returned detail changed the stored one")
		}
	})

	t.Run("GroupsAreIndependent", func(t *testing.T) {
		s := open(t)
		for _, name := range []string{"a", "b"} {
			_, err := s.PutGroup(ctx, store.GroupRecord{Name: name, State: "Empty"}, 0)
			wantNoError(t, err)
		}
		_, err := s.PutGroup(ctx, store.GroupRecord{Name: "a", State: "Stable"}, 1)
		wantNoError(t, err)

		// b is still at its first version, and writing it over its own
		// version works.
		b, err := s.PutGroup(ctx, store.GroupRecord{Name: "b", State: "Stable"}, 1)
		wantNoError(t, err)
		if b.Version != 2 {
			t.Errorf("b has version %d after its update, want 2", b.Version)
		}
		a, err := s.GetGroup(ctx, "a")
		wantNoError(t, err)
		if a.Version != 2 || a.State != "Stable" {
			t.Errorf("updating b changed a to %+v", a)
		}
	})
}
