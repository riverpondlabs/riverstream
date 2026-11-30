package engine

import (
	"testing"

	"github.com/riverpondlabs/riverstream/domain"
)

// TestNotifierKeepsAChannelWhileReadersWait has the channel a partition's
// readers wait on stay while any of them waits, and go when the last gives
// up, so that a partition nobody reads holds no entry.
func TestNotifierKeepsAChannelWhileReadersWait(t *testing.T) {
	n := newNotifier()
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}

	first, giveFirst := n.wait(ref)
	second, giveSecond := n.wait(ref)
	// Both wait on the one channel.
	if first != second {
		t.Error("two readers of a partition were given different channels")
	}
	if len(n.open) != 1 {
		t.Fatalf("after two waits %d partitions are open, want 1", len(n.open))
	}

	// One gives up: the other still waits.
	giveFirst()
	if len(n.open) != 1 {
		t.Fatalf("after one reader gave up %d partitions are open, want 1", len(n.open))
	}

	// The last gives up: the partition is let go.
	giveSecond()
	if len(n.open) != 0 {
		t.Errorf("after every reader gave up %d partitions are still open, want none", len(n.open))
	}

	// Giving up more than once is harmless.
	giveSecond()
	if len(n.open) != 0 {
		t.Errorf("after giving up twice %d partitions are still open, want none", len(n.open))
	}
}

// TestNotifierWakeClosesWhatReadersWaitOn has a wake close the channel the
// readers wait on and take the partition's entry, and a reader that gives up
// after the wake takes nothing else with it.
func TestNotifierWakeClosesWhatReadersWaitOn(t *testing.T) {
	n := newNotifier()
	ref := domain.PartitionRef{Stream: "orders", Partition: 0}

	ch, give := n.wait(ref)
	n.wake(ref)
	select {
	case <-ch:
	default:
		t.Fatal("the channel the reader waits on was not closed by the wake")
	}
	if len(n.open) != 0 {
		t.Fatalf("after the wake %d partitions are open, want none", len(n.open))
	}

	// A reader that subscribed before the wake gives up after it: the
	// entry is already gone, and nothing of another reader's is taken.
	fresh, giveFresh := n.wait(ref)
	give()
	if len(n.open) != 1 {
		t.Fatalf("after a stale reader gave up %d partitions are open, want 1", len(n.open))
	}
	// The fresh reader's channel is a new one, and is still open.
	select {
	case <-fresh:
		t.Fatal("a reader that subscribed after the wake got a closed channel")
	default:
	}
	giveFresh()
	if len(n.open) != 0 {
		t.Errorf("after the last reader gave up %d partitions are still open, want none", len(n.open))
	}
}
