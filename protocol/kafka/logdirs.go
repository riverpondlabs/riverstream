package kafka

import (
	stderrors "errors"

	"github.com/riverpondlabs/riverstream/domain"
	"github.com/riverpondlabs/riverstream/errors"
	"github.com/riverpondlabs/riverstream/store"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// describeLogDirs tells how much each partition asked for holds, and how much
// room is left where the records are: the storage's one directory, in the
// terms Kafka tells of its log directories. Nothing asked for is everything.
// What is asked for and is not there is left out, as Kafka leaves it: the
// answer is of what is stored, and a directory with none of what was asked
// for is not in it.
//
// A topic asked for with no partitions is asked for all of them.
func (s *Server) describeLogDirs(r *request, q *kmsg.DescribeLogDirsRequest) (*kmsg.DescribeLogDirsResponse, error) {
	resp := kmsg.NewDescribeLogDirsResponse()
	where := s.location()
	dir := defaults(&kmsg.DescribeLogDirsResponseDir{Dir: where.Dir})
	dir.TotalBytes, dir.UsableBytes = where.TotalBytes, where.UsableBytes

	asks := q.Topics
	if asks == nil {
		// A null array asks for every topic, each with all of its
		// partitions.
		streams, err := s.engine.ListStreams(r.ctx, nil)
		if err != nil {
			return nil, err
		}
		asks = make([]kmsg.DescribeLogDirsRequestTopic, 0, len(streams))
		for _, stream := range streams {
			asks = append(asks, kmsg.DescribeLogDirsRequestTopic{Topic: stream.Name})
		}
	}

	// A topic asked for twice is told of once, under the partitions of
	// both, and a partition asked for twice is told of once.
	at := map[string]int{}
	told := map[domain.PartitionRef]bool{}
	for _, t := range asks {
		stream, err := s.engine.GetStream(r.ctx, t.Topic)
		if err != nil {
			if !stderrors.Is(err, errors.UnknownStream) {
				return nil, err
			}
			continue
		}
		partitions := t.Partitions
		if len(partitions) == 0 {
			partitions = eachPartition(stream.Partitions)
		}
		for _, size := range s.engine.PartitionSizes(r.ctx, stream.Name, partitions) {
			if size.Err != nil {
				if stderrors.Is(size.Err, errors.UnknownPartition) {
					continue
				}
				return nil, size.Err
			}
			ref := domain.PartitionRef{Stream: stream.Name, Partition: size.Partition}
			if told[ref] {
				continue
			}
			told[ref] = true
			i, ok := at[stream.Name]
			if !ok {
				// A topic is told of where it was first asked for.
				i = len(dir.Topics)
				at[stream.Name] = i
				dir.Topics = append(dir.Topics, kmsg.DescribeLogDirsResponseDirTopic{Topic: stream.Name})
			}
			dir.Topics[i].Partitions = append(dir.Topics[i].Partitions, kmsg.DescribeLogDirsResponseDirTopicPartition{
				Partition: size.Partition,
				Size:      size.SizeBytes,
			})
		}
	}
	if len(dir.Topics) > 0 {
		resp.Dirs = []kmsg.DescribeLogDirsResponseDir{*dir}
	}
	return &resp, nil
}

// location is where the backend keeps the records, told of as the broker's
// one log directory. A backend that says nowhere has a nameless directory
// with no room to tell of, as a volume that cannot be told of has.
func (s *Server) location() store.Location {
	where := store.Location{TotalBytes: -1, UsableBytes: -1}
	if told, ok := s.engine.StorageLocation(); ok {
		where = told
	}
	return where
}

// eachPartition is the numbers of a stream's first n partitions.
func eachPartition(n int32) []int32 {
	out := make([]int32, n)
	for i := range out {
		out[i] = int32(i)
	}
	return out
}
