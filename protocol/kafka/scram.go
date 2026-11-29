package kafka

import (
	stderrors "errors"
	"maps"
	"slices"
	"strconv"

	"github.com/riverpondlabs/riverstream/auth"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// The codes the SCRAM admin APIs give the mechanisms, which are Kafka's.
const (
	scramUnknown int8 = 0
	scramSHA256  int8 = 1
	scramSHA512  int8 = 2
)

// scramMechanisms map the admin APIs' codes to the mechanisms' names.
var scramMechanisms = map[int8]string{scramSHA256: auth.ScramSHA256, scramSHA512: auth.ScramSHA512}

// scramCodeOf is the admin APIs' code for a mechanism, and whether it has one.
func scramCodeOf(mechanism string) (int8, bool) {
	for code, name := range scramMechanisms {
		if name == mechanism {
			return code, true
		}
	}
	return scramUnknown, false
}

// scramNameOf is the mechanism an admin API's code names, or errors.Unsupported
// for one the broker does not speak.
func scramNameOf(code int8) (string, error) {
	if name, ok := scramMechanisms[code]; ok {
		return name, nil
	}
	return "", errors.New(errors.Unsupported, "Unknown SCRAM mechanism code %d", code)
}

// noCredentials is said when the backend keeps no credentials to administer.
const noCredentials = "the broker's storage keeps no credentials"

// adminAllowed says whether the request comes from a client allowed to
// administer the broker. A listener that does not authenticate anyone has no
// boundary to enforce; one that does lets in only the principals it names as
// administrators.
func (s *Server) adminAllowed(r *request) bool {
	if s.cfg.Auth == nil || !s.cfg.Auth.Enabled() {
		return true
	}
	return slices.Contains(s.cfg.AdminPrincipals, r.Principal())
}

// notAdmin is the refusal of an administrator's request from a client that
// is not one.
func notAdmin() (errorCode, string) {
	return errClusterAuthorization, "the client is not an administrator of this broker"
}

// describeUserSCRAMCredentials tells of the SCRAM credentials users have,
// each with its mechanism and iteration count: for the users named, or for
// every user with one. A user named without one is told of as not found.
func (s *Server) describeUserSCRAMCredentials(r *request, q *kmsg.DescribeUserSCRAMCredentialsRequest) (*kmsg.DescribeUserSCRAMCredentialsResponse, error) {
	resp := kmsg.NewDescribeUserSCRAMCredentialsResponse()
	if !s.adminAllowed(r) {
		code, why := notAdmin()
		resp.ErrorCode, resp.ErrorMessage = int16(code), ptrOf(why)
		return &resp, nil
	}
	creds, ok := s.engine.Principals()
	if !ok {
		resp.ErrorCode, resp.ErrorMessage = int16(errUnsupportedVersion), ptrOf(noCredentials)
		return &resp, nil
	}
	held, err := creds.ListPrincipals(r.ctx)
	if err != nil {
		resp.ErrorCode, resp.ErrorMessage = int16(codeOf(err)), ptrOf(err.Error())
		return &resp, nil
	}
	byUser := map[string][]kmsg.DescribeUserSCRAMCredentialsResponseResultCredentialInfo{}
	for _, record := range held {
		code, is := scramCodeOf(record.Mechanism)
		if !is {
			continue
		}
		var cred auth.Credential
		if err := cred.UnmarshalBinary(record.Credential); err != nil {
			// One that cannot be read has nothing to tell of.
			continue
		}
		byUser[record.Name] = append(byUser[record.Name], kmsg.DescribeUserSCRAMCredentialsResponseResultCredentialInfo{Mechanism: code, Iterations: int32(cred.Iterations)})
	}
	describe := func(name string) kmsg.DescribeUserSCRAMCredentialsResponseResult {
		out := kmsg.DescribeUserSCRAMCredentialsResponseResult{User: name}
		infos, has := byUser[name]
		if !has {
			why := "The user " + name + " does not exist or has no SCRAM credentials."
			out.ErrorCode, out.ErrorMessage = int16(errResourceNotFound), &why
			return out
		}
		slices.SortFunc(infos, func(a, b kmsg.DescribeUserSCRAMCredentialsResponseResultCredentialInfo) int {
			return int(a.Mechanism) - int(b.Mechanism)
		})
		out.CredentialInfos = infos
		return out
	}
	if len(q.Users) == 0 {
		for _, name := range slices.Sorted(maps.Keys(byUser)) {
			resp.Results = append(resp.Results, describe(name))
		}
		return &resp, nil
	}
	seen := map[string]bool{}
	for _, u := range q.Users {
		if seen[u.Name] {
			why := "The user " + u.Name + " is named more than once."
			resp.Results = append(resp.Results, kmsg.DescribeUserSCRAMCredentialsResponseResult{User: u.Name, ErrorCode: int16(errDuplicateResource), ErrorMessage: &why})
			continue
		}
		seen[u.Name] = true
		resp.Results = append(resp.Results, describe(u.Name))
	}
	return &resp, nil
}

// alterUserSCRAMCredentials removes and stores users' SCRAM credentials, each
// on its own and the removals first, as at Kafka: a user may lose a
// credential and gain a new one in a request.
//
// A client sends a credential's salt and the password's key rather than the
// password, so that the password crosses the wire never; the broker derives
// what it keeps of them.
func (s *Server) alterUserSCRAMCredentials(r *request, q *kmsg.AlterUserSCRAMCredentialsRequest) (*kmsg.AlterUserSCRAMCredentialsResponse, error) {
	resp := kmsg.NewAlterUserSCRAMCredentialsResponse()
	answer := func(user string, code errorCode, why string) {
		out := kmsg.AlterUserSCRAMCredentialsResponseResult{User: user, ErrorCode: int16(code)}
		if code != errNone {
			out.ErrorMessage = &why
		}
		resp.Results = append(resp.Results, out)
	}
	if !s.adminAllowed(r) {
		code, why := notAdmin()
		for _, d := range q.Deletions {
			answer(d.Name, code, why)
		}
		for _, u := range q.Upsertions {
			answer(u.Name, code, why)
		}
		return &resp, nil
	}
	creds, ok := s.engine.Principals()
	if !ok {
		for range q.Deletions {
			answer("", errUnsupportedVersion, noCredentials)
		}
		for range q.Upsertions {
			answer("", errUnsupportedVersion, noCredentials)
		}
		return &resp, nil
	}

	for _, d := range q.Deletions {
		mechanism, err := scramNameOf(d.Mechanism)
		switch {
		case d.Name == "":
			answer(d.Name, errInvalidRequest, "Username must not be empty")
		case err != nil:
			answer(d.Name, errUnsupportedSASL, err.Error())
		default:
			err = creds.DeletePrincipal(r.ctx, d.Name, mechanism)
			switch {
			case err == nil:
				answer(d.Name, errNone, "")
			case stderrors.Is(err, errors.UnknownPrincipal):
				answer(d.Name, errResourceNotFound, "The user "+d.Name+" does not have a "+mechanism+" credential.")
			default:
				answer(d.Name, codeOf(err), err.Error())
			}
		}
	}
	for _, u := range q.Upsertions {
		mechanism, err := scramNameOf(u.Mechanism)
		switch {
		case u.Name == "":
			answer(u.Name, errInvalidRequest, "Username must not be empty")
			continue
		case err != nil:
			answer(u.Name, errUnsupportedSASL, err.Error())
			continue
		case u.Iterations < auth.MinIterations || u.Iterations > auth.MaxIterations:
			answer(u.Name, errUnsupportedSASL, "Iterations must be between "+strconv.Itoa(auth.MinIterations)+" and "+strconv.Itoa(auth.MaxIterations))
			continue
		case len(u.Salt) == 0:
			answer(u.Name, errUnsupportedSASL, "Salt must not be empty")
			continue
		}
		// The password's key has to be as long as the hash's digest.
		cred, err := auth.NewCredentialFromSalted(mechanism, u.SaltedPassword, u.Salt, int(u.Iterations))
		if err != nil {
			answer(u.Name, errInvalidRequest, err.Error())
			continue
		}
		raw, err := cred.AppendBinary(nil)
		if err == nil {
			err = creds.UpsertPrincipal(r.ctx, store.PrincipalCredential{Name: u.Name, Mechanism: mechanism, Credential: raw})
		}
		if err != nil {
			answer(u.Name, codeOf(err), err.Error())
		} else {
			answer(u.Name, errNone, "")
		}
	}
	return &resp, nil
}

// ptrOf returns a pointer to the string.
func ptrOf(s string) *string { return &s }
