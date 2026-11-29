package storetest

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
)

func testPrincipals(t *testing.T, open func(*testing.T) store.Store) {
	ctx := context.Background()
	s := open(t)
	if got, want := s.Capabilities(), store.CapabilitiesOf(s); got != want {
		t.Fatalf("Capabilities = %+v, but the interfaces say %+v", got, want)
	}
	if !store.CapabilitiesOf(s).Principals {
		t.Skip("the backend does not hold principals")
	}
	principals, ok := store.AsPrincipalStore(s)
	if !ok {
		t.Fatal("the backend says it holds principals but does not implement PrincipalStore")
	}

	t.Run("UpsertGetDelete", func(t *testing.T) {
		_, err := principals.GetPrincipal(ctx, "alice", "SCRAM-SHA-256")
		wantCode(t, err, errors.UnknownPrincipal)
		wantCode(t, principals.DeletePrincipal(ctx, "alice", "SCRAM-SHA-256"), errors.UnknownPrincipal)

		wantNoError(t, principals.UpsertPrincipal(ctx, store.PrincipalCredential{Name: "alice", Mechanism: "SCRAM-SHA-256", Credential: []byte("first")}))
		got, err := principals.GetPrincipal(ctx, "alice", "SCRAM-SHA-256")
		wantNoError(t, err)
		if got.Name != "alice" || got.Mechanism != "SCRAM-SHA-256" || !bytes.Equal(got.Credential, []byte("first")) {
			t.Errorf("GetPrincipal returned %+v", got)
		}

		// A user holds a credential per mechanism, and an upsert
		// replaces only the one for its mechanism.
		wantNoError(t, principals.UpsertPrincipal(ctx, store.PrincipalCredential{Name: "alice", Mechanism: "SCRAM-SHA-512", Credential: []byte("other")}))
		wantNoError(t, principals.UpsertPrincipal(ctx, store.PrincipalCredential{Name: "alice", Mechanism: "SCRAM-SHA-256", Credential: []byte("second")}))
		got, err = principals.GetPrincipal(ctx, "alice", "SCRAM-SHA-256")
		wantNoError(t, err)
		if !bytes.Equal(got.Credential, []byte("second")) {
			t.Errorf("the credential is %q, want the upserted one", got.Credential)
		}
		got, err = principals.GetPrincipal(ctx, "alice", "SCRAM-SHA-512")
		wantNoError(t, err)
		if !bytes.Equal(got.Credential, []byte("other")) {
			t.Errorf("the other mechanism's credential is %q, want it untouched", got.Credential)
		}

		wantNoError(t, principals.DeletePrincipal(ctx, "alice", "SCRAM-SHA-256"))
		_, err = principals.GetPrincipal(ctx, "alice", "SCRAM-SHA-256")
		wantCode(t, err, errors.UnknownPrincipal)
		_, err = principals.GetPrincipal(ctx, "alice", "SCRAM-SHA-512")
		wantNoError(t, err)
	})

	t.Run("List", func(t *testing.T) {
		for _, name := range []string{"bob", "carol"} {
			wantNoError(t, principals.UpsertPrincipal(ctx, store.PrincipalCredential{Name: name, Mechanism: "PLAIN", Credential: []byte("pw")}))
		}
		all, err := principals.ListPrincipals(ctx)
		wantNoError(t, err)
		have := make([]string, len(all))
		for i, p := range all {
			have[i] = p.Name + "/" + p.Mechanism
		}
		slices.Sort(have)
		want := []string{"alice/SCRAM-SHA-512", "bob/PLAIN", "carol/PLAIN"}
		if !slices.Equal(have, want) {
			t.Errorf("ListPrincipals = %v, want %v", have, want)
		}
	})

	t.Run("CredentialIsCopied", func(t *testing.T) {
		credential := []byte("secret")
		wantNoError(t, principals.UpsertPrincipal(ctx, store.PrincipalCredential{Name: "dave", Mechanism: "PLAIN", Credential: credential}))
		credential[0] = 'S'
		got, err := principals.GetPrincipal(ctx, "dave", "PLAIN")
		wantNoError(t, err)
		if !bytes.Equal(got.Credential, []byte("secret")) {
			t.Errorf("the credential is %q, want it unchanged by the caller", got.Credential)
		}
	})
}
