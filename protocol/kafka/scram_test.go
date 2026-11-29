package kafka_test

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/internal/metrics"
	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"github.com/riverpondlabs/riverstream/store/mem"
	"github.com/twmb/franz-go/pkg/kmsg"
	"golang.org/x/crypto/pbkdf2"
)

// scramSalted is the password's key as a Kafka admin client computes and
// sends it: PBKDF2 over the password with the salt, never the password.
func scramSalted(password string, salt []byte, iterations int, size int) []byte {
	newHash := sha256.New
	if size == sha512.Size {
		newHash = sha512.New
	}
	return pbkdf2.Key([]byte(password), salt, iterations, size, newHash)
}

// The SCRAM admin APIs (KIP-554) manage users' credentials as a Kafka admin
// client does: a client sends a credential's salt and the password's key,
// and is told of each user's mechanisms and iteration counts.
func TestUserSCRAMCredentials(t *testing.T) {
	b := startBroker(t, nil, nil)
	c := dial(t, b)
	ctx := context.Background()

	describe := func(users ...string) []kmsg.DescribeUserSCRAMCredentialsResponseResult {
		t.Helper()
		var wanted []kmsg.DescribeUserSCRAMCredentialsRequestUser
		for _, u := range users {
			wanted = append(wanted, kmsg.DescribeUserSCRAMCredentialsRequestUser{Name: u})
		}
		resp := ask[*kmsg.DescribeUserSCRAMCredentialsResponse](ctx, t, c, &kmsg.DescribeUserSCRAMCredentialsRequest{Users: wanted})
		if resp.ErrorCode != 0 {
			t.Fatalf("DescribeUserSCRAMCredentials: error %d, %v", resp.ErrorCode, resp.ErrorMessage)
		}
		return resp.Results
	}
	alter := func(deletions []kmsg.AlterUserSCRAMCredentialsRequestDeletion, upsertions []kmsg.AlterUserSCRAMCredentialsRequestUpsertion) []kmsg.AlterUserSCRAMCredentialsResponseResult {
		t.Helper()
		return ask[*kmsg.AlterUserSCRAMCredentialsResponse](ctx, t, c, &kmsg.AlterUserSCRAMCredentialsRequest{Deletions: deletions, Upsertions: upsertions}).Results
	}
	codes := func(results []kmsg.AlterUserSCRAMCredentialsResponseResult) []int16 {
		out := make([]int16, len(results))
		for i, r := range results {
			out[i] = r.ErrorCode
		}
		return out
	}

	// Nobody has a credential to begin with.
	if got := describe(); len(got) != 0 {
		t.Errorf("with no credential held: %+v", got)
	}
	if got := describe("alice"); len(got) != 1 || got[0].ErrorCode != 91 || got[0].ErrorMessage == nil {
		t.Errorf("a user without one: %+v", got)
	}

	// One is stored for each hash, and told of.
	salt256, salt512 := []byte("salt for alice 256"), []byte("salt for alice 512")
	upsertions := []kmsg.AlterUserSCRAMCredentialsRequestUpsertion{
		{Name: "alice", Mechanism: 1, Iterations: 4096, Salt: salt256, SaltedPassword: scramSalted("open-sesame", salt256, 4096, sha256.Size)},
		{Name: "alice", Mechanism: 2, Iterations: 8192, Salt: salt512, SaltedPassword: scramSalted("open-sesame", salt512, 8192, sha512.Size)},
		{Name: "bob", Mechanism: 2, Iterations: 16384, Salt: salt512, SaltedPassword: scramSalted("other", salt512, 16384, sha512.Size)},
	}
	if got := codes(alter(nil, upsertions)); !slices.Equal(got, []int16{0, 0, 0}) {
		t.Fatalf("storing: %v", got)
	}
	held := describe()
	if len(held) != 2 || held[0].User != "alice" || len(held[0].CredentialInfos) != 2 || held[0].CredentialInfos[0].Mechanism != 1 || held[0].CredentialInfos[0].Iterations != 4096 || held[0].CredentialInfos[1].Mechanism != 2 || held[0].CredentialInfos[1].Iterations != 8192 || held[1].User != "bob" || len(held[1].CredentialInfos) != 1 {
		t.Errorf("every user: %+v", held)
	}
	// Named, in the order named, with one named twice refused as such.
	named := describe("bob", "bob", "nobody", "alice")
	if len(named) != 4 || named[0].ErrorCode != 0 || named[1].ErrorCode != 92 || named[2].ErrorCode != 91 || named[3].ErrorCode != 0 || len(named[3].CredentialInfos) != 2 {
		t.Errorf("by name: %+v", named)
	}

	// A user may lose one and gain a new one in a request: the removals
	// go first.
	got := alter(
		[]kmsg.AlterUserSCRAMCredentialsRequestDeletion{{Name: "alice", Mechanism: 2}},
		[]kmsg.AlterUserSCRAMCredentialsRequestUpsertion{{Name: "alice", Mechanism: 2, Iterations: 4096, Salt: salt512, SaltedPassword: scramSalted("new", salt512, 4096, sha512.Size)}},
	)
	if !slices.Equal(codes(got), []int16{0, 0}) {
		t.Errorf("replacing: %+v", got)
	}
	if after := describe("alice"); after[0].CredentialInfos[1].Iterations != 4096 {
		t.Errorf("the new credential is %+v", after[0].CredentialInfos)
	}

	// What cannot be done is refused for its own item, with what is wrong.
	refused := alter(
		[]kmsg.AlterUserSCRAMCredentialsRequestDeletion{
			{Name: "alice", Mechanism: 1},
			{Name: "alice", Mechanism: 1},
			{Name: "", Mechanism: 1},
			{Name: "alice", Mechanism: 7},
		},
		[]kmsg.AlterUserSCRAMCredentialsRequestUpsertion{
			{Name: "", Mechanism: 1, Iterations: 4096, Salt: salt256, SaltedPassword: scramSalted("x", salt256, 4096, sha256.Size)},
			{Name: "carol", Mechanism: 0, Iterations: 4096, Salt: salt256, SaltedPassword: scramSalted("x", salt256, 4096, sha256.Size)},
			{Name: "carol", Mechanism: 1, Iterations: 1024, Salt: salt256, SaltedPassword: scramSalted("x", salt256, 1024, sha256.Size)},
			{Name: "carol", Mechanism: 1, Iterations: 4096, Salt: nil, SaltedPassword: scramSalted("x", salt256, 4096, sha256.Size)},
			{Name: "carol", Mechanism: 1, Iterations: 4096, Salt: salt256, SaltedPassword: []byte("short")},
		},
	)
	if want := []int16{0, 91, 42, 33, 42, 33, 33, 33, 42}; !slices.Equal(codes(refused), want) {
		t.Errorf("refused %v, want %v", codes(refused), want)
	}
	for _, r := range refused[1:] {
		if r.ErrorMessage == nil || *r.ErrorMessage == "" {
			t.Errorf("%+v says nothing of what is wrong", r)
		}
	}
	if left := describe(); len(left) != 2 || len(left[0].CredentialInfos) != 1 || left[0].CredentialInfos[0].Mechanism != 2 {
		t.Errorf("alice is left with %+v", left)
	}
}

// A broker that keeps count is told of the connections taken and of the
// requests answered, and of nothing it did not do.
func TestObserverIsTold(t *testing.T) {
	counts := metrics.New()
	b := startServer(t, kafka.Config{ClusterID: "test-cluster", Logger: quiet(), Observer: counts}, mem.New(), nil, nil)
	c := dial(t, b)
	ctx := context.Background()
	createTopic(ctx, t, c, "orders", 1)
	produce(ctx, t, c, 12, "orders", 0, oneRecord("k", "v"))
	fetch(ctx, t, c, 12, "orders", 0, 0, fetchOptions{})
	ask[*kmsg.ApiVersionsResponse](ctx, t, c, &kmsg.ApiVersionsRequest{Version: 3})

	stats := counts.Snapshot()
	if stats.Connections != 1 || stats.Open != 1 || stats.Requests != 4 {
		t.Fatalf("the counts are %+v", stats)
	}
	var apis []string
	var read, written int64
	for _, a := range stats.APIs {
		apis = append(apis, a.API)
		if a.Requests != 1 || a.BytesRead == 0 || a.BytesWritten == 0 {
			t.Errorf("%s: %+v", a.API, a)
		}
		read += a.BytesRead
		written += a.BytesWritten
	}
	if !slices.Equal(apis, []string{"ApiVersions", "CreateTopics", "Fetch", "Produce"}) || stats.BytesRead != read || stats.BytesWritten != written {
		t.Errorf("the APIs are %q with %d read and %d written; want the four in order, with the sums", apis, stats.BytesRead, stats.BytesWritten)
	}
	// The connection let go is told of once the broker has seen it go.
	_ = c.Close()
	deadline := time.Now().Add(5 * time.Second)
	for counts.Snapshot().Open != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("a closed connection is still counted open: %+v", counts.Snapshot())
		}
		time.Sleep(10 * time.Millisecond)
	}
	// What is told reads as Prometheus does, and every API named is in it.
	var out strings.Builder
	if err := counts.WritePrometheus(&out); err != nil {
		t.Fatal(err)
	}
	for _, api := range apis {
		if !strings.Contains(out.String(), `riverstream_requests_total{api="`+api+`"} 1`) {
			t.Errorf("the output does not tell of %s:\n%s", api, out.String())
		}
	}
}
