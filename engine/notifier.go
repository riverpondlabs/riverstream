package engine

import (
	"sync"

	"github.com/riverpondlabs/riverstream/store"
)

// notifier wakes the reads that wait on a partition when records arrive in
// it.
//
// A read subscribes before it first reads the partition, so that records
// appended while it reads still wake it. A wake closes the channel every
// reader of the partition is waiting on; the next reader to subscribe gets a
// channel of its own.
type notifier struct {
	mu   sync.Mutex
	open map[store.PartitionRef]chan struct{}
}

func newNotifier() notifier {
	return notifier{open: map[store.PartitionRef]chan struct{}{}}
}

// wait returns a channel that is closed the next time the partition gets
// records. Until then, every caller gets the same channel.
func (n *notifier) wait(ref store.PartitionRef) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	ch, ok := n.open[ref]
	if !ok {
		ch = make(chan struct{})
		n.open[ref] = ch
	}
	return ch
}

// wake closes the channel readers of the partition wait on, if there is one.
func (n *notifier) wake(ref store.PartitionRef) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if ch, ok := n.open[ref]; ok {
		close(ch)
		delete(n.open, ref)
	}
}
