package kafka_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/riverpondlabs/riverstream/protocol/kafka"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/riverpondlabs/riverstream/store/sqlite"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// sizesIn are the bytes each partition of each topic in a DescribeLogDirs
// answer holds, by topic and partition. The answer is checked to be of one
// directory with no error in it, and of replicas that lag nowhere and are
// not from the future.
func sizesIn(t *testing.T, resp *kmsg.DescribeLogDirsResponse) map[string]map[int32]int64 {
	t.Helper()
	if len(resp.Dirs) != 1 || resp.Dirs[0].ErrorCode != 0 {
		t.Fatalf("DescribeLogDirs: the answer is of %d directories: %+v", len(resp.Dirs), resp.Dirs)
	}
	out := map[string]map[int32]int64{}
	for _, topic := range resp.Dirs[0].Topics {
		out[topic.Topic] = map[int32]int64{}
		for _, p := range topic.Partitions {
			if p.OffsetLag != 0 || p.IsFuture {
				t.Errorf("%s/%d lags by %d, future %t; want a replica in step and of the present", topic.Topic, p.Partition, p.OffsetLag, p.IsFuture)
			}
			out[topic.Topic][p.Partition] = p.Size
		}
	}
	return out
}

// topicsIn are the topics of a DescribeLogDirs answer, in the order told.
func topicsIn(resp *kmsg.DescribeLogDirsResponse) []string {
	var out []string
	for _, topic := range resp.Dirs[0].Topics {
		out = append(out, topic.Topic)
	}
	return out
}

// sameSizes says whether two size maps tell of the same bytes.
func sameSizes(a, b map[string]map[int32]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for topic, sizes := range a {
		other, ok := b[topic]
		if !ok || !maps.Equal(sizes, other) {
			return false
		}
	}
	return true
}

// DescribeLogDirs tells how much each partition's log holds, in the storage's
// one directory: of everything when nothing is asked for, of what was asked
// for and is there, and of nothing that is not.
func TestDescribeLogDirs(t *testing.T) {
	b := startBroker(t, nil, nil)
	ctx := context.Background()
	c := dial(t, b)
	createTopic(ctx, t, c, "orders", 2)
	createTopic(ctx, t, c, "empty", 1)
	small, big := oneRecord("k", "v"), records("k", time.Now().UnixMilli()-1000, "a", "b", "c")
	produce(ctx, t, c, 3, "orders", 0, small)
	produce(ctx, t, c, 3, "orders", 1, big)

	everything := map[string]map[int32]int64{"empty": {0: 0}, "orders": {0: int64(len(small)), 1: int64(len(big))}}
	cases := []struct {
		name string
		asks []kmsg.DescribeLogDirsRequestTopic
		// want is what is held; nothing, when the answer has no directory.
		want map[string]map[int32]int64
		// order is the topics as they are told, when they are.
		order []string
	}{
		{"a partition", []kmsg.DescribeLogDirsRequestTopic{{Topic: "orders", Partitions: []int32{1}}}, map[string]map[int32]int64{"orders": {1: int64(len(big))}}, []string{"orders"}},
		{"a topic with no partitions, which asks for all of them", []kmsg.DescribeLogDirsRequestTopic{{Topic: "orders"}}, map[string]map[int32]int64{"orders": {0: int64(len(small)), 1: int64(len(big))}}, []string{"orders"}},
		{"a topic that is not there", []kmsg.DescribeLogDirsRequestTopic{{Topic: "nope"}}, nil, nil},
		{"a partition that is not there", []kmsg.DescribeLogDirsRequestTopic{{Topic: "orders", Partitions: []int32{7}}}, nil, nil},
		{"a partition that is not there among ones that are", []kmsg.DescribeLogDirsRequestTopic{{Topic: "orders", Partitions: []int32{7, 0}}}, map[string]map[int32]int64{"orders": {0: int64(len(small))}}, []string{"orders"}},
		{"asked for twice", []kmsg.DescribeLogDirsRequestTopic{{Topic: "orders", Partitions: []int32{0}}, {Topic: "orders", Partitions: []int32{0, 1}}, {Topic: "empty", Partitions: []int32{0}}}, map[string]map[int32]int64{"orders": {0: int64(len(small)), 1: int64(len(big))}, "empty": {0: 0}}, []string{"orders", "empty"}},
		{"nothing, as an empty array", []kmsg.DescribeLogDirsRequestTopic{}, nil, nil},
	}
	for _, version := range []int16{0, 2, 4} {
		t.Run("version "+strconv.Itoa(int(version)), func(t *testing.T) {
			resp := ask[*kmsg.DescribeLogDirsResponse](ctx, t, c, &kmsg.DescribeLogDirsRequest{Version: version})
			// Everything, in the directory the in-memory backend names,
			// which is on no disk: versions that can tell of a volume
			// tell of none.
			dir := resp.Dirs[0]
			if dir.Dir != ":memory:" {
				t.Errorf("the directory is %q, want the backend's", dir.Dir)
			}
			if version >= 3 && resp.ErrorCode != 0 {
				t.Errorf("the answer's error is %d", resp.ErrorCode)
			}
			if version >= 4 && (dir.TotalBytes != -1 || dir.UsableBytes != -1) {
				t.Errorf("the volume is %d bytes, %d usable; want -1 and -1, as of no disk", dir.TotalBytes, dir.UsableBytes)
			}
			if got := sizesIn(t, resp); !sameSizes(got, everything) {
				t.Errorf("everything is %v, want %v", got, everything)
			}
			if !slices.Equal(topicsIn(resp), []string{"empty", "orders"}) {
				t.Errorf("the topics are told as %q, want by name", topicsIn(resp))
			}
			for i := range dir.Topics {
				for j, p := range dir.Topics[i].Partitions {
					if p.Partition != int32(j) {
						t.Errorf("%s tells partition %d at place %d, want them by number", dir.Topics[i].Topic, p.Partition, j)
					}
				}
			}

			for _, k := range cases {
				t.Run(k.name, func(t *testing.T) {
					resp := ask[*kmsg.DescribeLogDirsResponse](ctx, t, c, &kmsg.DescribeLogDirsRequest{Version: version, Topics: k.asks})
					if k.want == nil {
						if len(resp.Dirs) != 0 {
							t.Fatalf("the answer is of directories: %+v, want none", resp.Dirs)
						}
						return
					}
					if got := sizesIn(t, resp); !sameSizes(got, k.want) {
						t.Errorf("told of %v, want %v", got, k.want)
					}
					if got := topicsIn(resp); !slices.Equal(got, k.order) {
						t.Errorf("the topics are told as %q, want %q", got, k.order)
					}
				})
			}
		})
	}
}

// On the wire, version 0 is the plainest: the throttle, then one directory
// with one topic and one partition, with no error of the answer and no tags.
func TestDescribeLogDirsOnTheWire(t *testing.T) {
	b := startBroker(t, nil, nil)
	ctx := context.Background()
	c := dial(t, b)
	createTopic(ctx, t, c, "t", 1)
	batch := oneRecord("k", "v")
	produce(ctx, t, c, 3, "t", 0, batch)

	conn := rawConn(t, b)
	frame := []byte{0, 35, 0, 0, 0, 0, 0, 1, 0, 11}
	frame = append(frame, "riverstream"...)
	frame = append(frame, 0, 0, 0, 1, 0, 1, 't', 0, 0, 0, 1, 0, 0, 0, 0)
	send(t, conn, frame)
	answer, ok := receive(t, conn)
	if !ok {
		t.Fatal("the broker did not answer")
	}
	want := []byte{0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 8}
	want = append(want, ":memory:"...)
	want = append(want, 0, 0, 0, 1, 0, 1, 't', 0, 0, 0, 1, 0, 0, 0, 0)
	want = binary.BigEndian.AppendUint64(want, uint64(len(batch)))
	want = binary.BigEndian.AppendUint64(want, 0)
	want = append(want, 0)
	if !bytes.Equal(answer, want) {
		t.Errorf("the answer is % x, want % x", answer, want)
	}
}

// Over a file, the directory is the one the file is in and the room is its
// volume's; a memory database is told of as nowhere, like the in-memory
// backend.
func TestDescribeLogDirsOfAFile(t *testing.T) {
	dir := t.TempDir()
	file, err := sqlite.Open(context.Background(), filepath.Join(dir, "stream.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })
	inMemory, err := sqlite.Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("Open a memory database: %v", err)
	}
	t.Cleanup(func() { _ = inMemory.Close() })

	abs, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name    string
		backend store.Store
		dir     string
		// room says whether the volume's room is told of.
		room bool
	}{
		{"a file", file, abs, true},
		{"a memory database", inMemory, ":memory:", false},
	}
	for _, k := range cases {
		t.Run(k.name, func(t *testing.T) {
			b := startServer(t, kafka.Config{ClusterID: "test-cluster", Logger: quiet()}, k.backend, nil, nil)
			ctx := context.Background()
			c := dial(t, b)
			createTopic(ctx, t, c, "orders", 1)
			for _, version := range []int16{0, 4} {
				resp := ask[*kmsg.DescribeLogDirsResponse](ctx, t, c, &kmsg.DescribeLogDirsRequest{Version: version})
				got := sizesIn(t, resp)
				if want := map[string]map[int32]int64{"orders": {0: 0}}; !sameSizes(got, want) {
					t.Errorf("version %d: told of %v, want %v", version, got, want)
				}
				told := resp.Dirs[0]
				if told.Dir != k.dir {
					t.Errorf("version %d: the directory is %q, want %q", version, told.Dir, k.dir)
				}
				switch {
				case version < 4:
					// The room came with version 4; before it
					// there is nothing to read.
				case !k.room:
					if told.TotalBytes != -1 || told.UsableBytes != -1 {
						t.Errorf("version %d: the room is %d bytes, %d usable; want -1 and -1", version, told.TotalBytes, told.UsableBytes)
					}
				default:
					if told.TotalBytes <= 0 || told.UsableBytes <= 0 || told.UsableBytes > told.TotalBytes {
						t.Errorf("version %d: the volume has %d bytes, %d usable; want room, and no more usable than there is", version, told.TotalBytes, told.UsableBytes)
					}
				}
			}
		})
	}
}
