package engine

import (
	"context"

	"github.com/riverpondlabs/riverstream/domain"
)

// PartitionSize is how much a partition's log holds.
type PartitionSize struct {
	// Partition is the partition's number.
	Partition int32
	// SizeBytes is the encoded size of the records in the partition's log.
	SizeBytes int64
	// Err is why the size could not be told, such as errors.UnknownPartition.
	Err error
}

// PartitionSizes tells how much each partition's log holds, in the order the
// partitions were asked for. A partition that does not exist is an error in
// its place.
func (e *Engine) PartitionSizes(ctx context.Context, stream string, partitions []int32) []PartitionSize {
	refs := make([]domain.PartitionRef, len(partitions))
	for i, p := range partitions {
		refs[i] = domain.PartitionRef{Stream: stream, Partition: p}
	}
	told, err := e.store.WatermarksMany(ctx, refs)
	if err != nil {
		sizes := make([]PartitionSize, len(partitions))
		for i, p := range partitions {
			sizes[i] = PartitionSize{Partition: p, Err: err}
		}
		return sizes
	}
	sizes := make([]PartitionSize, len(told))
	for i, one := range told {
		sizes[i] = PartitionSize{Partition: one.Ref.Partition, SizeBytes: one.Watermarks.SizeBytes, Err: one.Err}
	}
	return sizes
}
