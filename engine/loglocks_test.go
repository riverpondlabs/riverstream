package engine

import (
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
)

func TestAPartitionIsLockedOnlyWhileItIsHeld(t *testing.T) {
	var l logLocks
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}
	first := l.read(ref)
	second := l.read(ref)
	if got := l.taken(); got != 1 {
		t.Fatalf("two reads of a partition hold %d partitions, want 1", got)
	}
	first()
	// It is safe to let a read's lock go twice.
	first()
	if got := l.taken(); got != 1 {
		t.Errorf("one of two reads let go leaves %d partitions held, want 1", got)
	}
	second()
	if got := l.taken(); got != 0 {
		t.Errorf("the last read let go leaves %d partitions held, want none", got)
	}

	write := l.write(ref)
	if got := l.taken(); got != 1 {
		t.Errorf("a write holds %d partitions, want 1", got)
	}
	write()
	write()
	if got := l.taken(); got != 0 {
		t.Errorf("the write let go leaves %d partitions held, want none", got)
	}
}
