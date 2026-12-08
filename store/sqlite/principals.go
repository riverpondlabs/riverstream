package sqlite

import (
	"context"
	"database/sql"
	stderrors "errors"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

// UpsertPrincipal stores a credential, replacing the user's earlier one for
// the same mechanism.
func (b *Backend) UpsertPrincipal(ctx context.Context, principal store.PrincipalCredential) error {
	return update(ctx, b.catalog, func(tx *sql.Tx) error {
		return run(ctx, tx, `
			insert into principals (name, mechanism, credential) values (?, ?, ?)
			on conflict (name, mechanism) do update set credential = excluded.credential`,
			principal.Name, principal.Mechanism, principal.Credential)
	})
}

// DeletePrincipal removes a credential.
func (b *Backend) DeletePrincipal(ctx context.Context, name, mechanism string) error {
	return update(ctx, b.catalog, func(tx *sql.Tx) error {
		return exec(ctx, tx, errors.New(errors.UnknownPrincipal, "user %q has no %s credential", name, mechanism),
			`delete from principals where name = ? and mechanism = ?`, name, mechanism)
	})
}

// GetPrincipal returns a credential.
func (b *Backend) GetPrincipal(ctx context.Context, name, mechanism string) (store.PrincipalCredential, error) {
	principal := store.PrincipalCredential{Name: name, Mechanism: mechanism}
	err := query(ctx, b.catalog, func(tx *sql.Tx) error {
		err := tx.QueryRowContext(ctx, `select credential from principals where name = ? and mechanism = ?`, name, mechanism).Scan(&principal.Credential)
		if stderrors.Is(err, sql.ErrNoRows) {
			return errors.New(errors.UnknownPrincipal, "user %q has no %s credential", name, mechanism)
		}
		return wrap(err)
	})
	return principal, err
}

// ListPrincipals returns every credential.
func (b *Backend) ListPrincipals(ctx context.Context) ([]store.PrincipalCredential, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) ([]store.PrincipalCredential, error) {
		rows, err := tx.QueryContext(ctx, `select name, mechanism, credential from principals order by name, mechanism`)
		if err != nil {
			return nil, wrap(err)
		}
		defer closeRows(rows)
		var principals []store.PrincipalCredential
		for rows.Next() {
			var p store.PrincipalCredential
			if err := rows.Scan(&p.Name, &p.Mechanism, &p.Credential); err != nil {
				return nil, wrap(err)
			}
			principals = append(principals, p)
		}
		return principals, wrap(rows.Err())
	})
}

// MetaGet returns a setting.
func (b *Backend) MetaGet(ctx context.Context, key string) (string, error) {
	return read(ctx, b.catalog, func(tx *sql.Tx) (string, error) {
		var value string
		err := tx.QueryRowContext(ctx, `select value from meta where key = ?`, key).Scan(&value)
		if stderrors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		return value, wrap(err)
	})
}

// MetaPut sets a setting.
func (b *Backend) MetaPut(ctx context.Context, key, value string) error {
	return update(ctx, b.catalog, func(tx *sql.Tx) error {
		return run(ctx, tx, `
			insert into meta (key, value) values (?, ?)
			on conflict (key) do update set value = excluded.value`, key, value)
	})
}
