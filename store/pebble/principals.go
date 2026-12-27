package pebble

import (
	"bytes"
	"context"
	"slices"
	"strings"

	"github.com/cockroachdb/pebble/v2"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// UpsertPrincipal stores a credential, replacing the user's earlier one for
// the same mechanism.
func (b *Backend) UpsertPrincipal(ctx context.Context, principal store.PrincipalCredential) error {
	return update(ctx, b, func(tx *writes) error {
		// set copies the credential into the write, so it stays the
		// caller's.
		tx.set(userKey(principal.Name, principal.Mechanism), principal.Credential)
		return nil
	})
}

// DeletePrincipal removes a credential.
func (b *Backend) DeletePrincipal(ctx context.Context, name, mechanism string) error {
	return update(ctx, b, func(tx *writes) error {
		_, ok, err := get(b.db, userKey(name, mechanism))
		if err != nil {
			return err
		}
		if !ok {
			return errors.New(errors.UnknownPrincipal, "user %q has no %s credential", name, mechanism)
		}
		tx.delete(userKey(name, mechanism))
		return nil
	})
}

// GetPrincipal returns a credential.
func (b *Backend) GetPrincipal(ctx context.Context, name, mechanism string) (store.PrincipalCredential, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (store.PrincipalCredential, error) {
		v, ok, err := get(snap, userKey(name, mechanism))
		if err != nil {
			return store.PrincipalCredential{}, err
		}
		if !ok {
			return store.PrincipalCredential{}, errors.New(errors.UnknownPrincipal, "user %q has no %s credential", name, mechanism)
		}
		return store.PrincipalCredential{Name: name, Mechanism: mechanism, Credential: v}, nil
	})
}

// ListPrincipals returns every credential, by user and then mechanism. The
// credentials are kept by the length of the user's name before the name, so
// they are sorted here rather than in the store.
func (b *Backend) ListPrincipals(ctx context.Context) ([]store.PrincipalCredential, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) ([]store.PrincipalCredential, error) {
		iter, err := snap.NewIter(&pebble.IterOptions{LowerBound: []byte{userPrefix}, UpperBound: []byte{userPrefix + 1}})
		if err != nil {
			return nil, wrap(err)
		}
		defer closeIter(iter)
		var principals []store.PrincipalCredential
		var raw []byte
		for iter.First(); iter.Valid(); iter.Next() {
			name, mechanism, ok := splitUserKey(iter.Key())
			if !ok {
				return nil, errors.New(errors.Unavailable, "a key in the credentials")
			}
			raw, err = iter.ValueAndErr()
			if err != nil {
				return nil, wrap(err)
			}
			principals = append(principals, store.PrincipalCredential{Name: name, Mechanism: mechanism, Credential: bytes.Clone(raw)})
		}
		slices.SortFunc(principals, func(a, c store.PrincipalCredential) int {
			if byName := strings.Compare(a.Name, c.Name); byName != 0 {
				return byName
			}
			return strings.Compare(a.Mechanism, c.Mechanism)
		})
		return principals, wrap(iter.Error())
	})
}

// MetaGet returns a setting.
func (b *Backend) MetaGet(ctx context.Context, key string) (string, error) {
	return read(ctx, b, func(snap *pebble.Snapshot) (string, error) {
		v, ok, err := get(snap, metaKey(key))
		if err != nil || !ok {
			return "", err
		}
		return string(v), nil
	})
}

// MetaPut sets a setting.
func (b *Backend) MetaPut(ctx context.Context, key, value string) error {
	return update(ctx, b, func(tx *writes) error {
		tx.set(metaKey(key), []byte(value))
		return nil
	})
}
