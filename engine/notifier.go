package engine

import (
	"sync"

	"github.com/riverpondlabs/riverstream/domain"
)

// notifier wakes the reads that wait on a partition when records arrive in
// it.
//
// A read subscribes before it first reads the partition, so that records
// appended while it reads still wake it. A wake closes the channel every
// reader of the partition is waiting on; the next reader to subscribe gets a
// channel of its own. A reader that is done waiting gives its subscription
// up, and the last one to do so takes the channel with it: a partition
// nobody reads holds no entry.
type notifier struct {
	mu   sync.Mutex
	open map[domain.PartitionRef]*subscription
}

// subscription is a channel readers of a partition wait on, and how many are
// waiting on it.
type subscription struct {
	ch     chan struct{}
	waited int
}

func newNotifier() notifier {
	return notifier{open: map[domain.PartitionRef]*subscription{}}
}

// wait returns a channel that is closed the next time the partition gets
// records, and what gives the subscription up when the caller is done
// waiting. Until then, every caller gets the same channel.
func (n *notifier) wait(ref domain.PartitionRef) (<-chan struct{}, func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	sub, ok := n.open[ref]
	if !ok {
		sub = &subscription{ch: make(chan struct{})}
		n.open[ref] = sub
	}
	sub.waited++
	var once sync.Once
	return sub.ch, func() {
		once.Do(func() { n.release(ref, sub) })
	}
}

// release gives up a subscription. The last reader to do so takes the
// channel with it, unless a wake already closed it.
func (n *notifier) release(ref domain.PartitionRef, sub *subscription) {
	n.mu.Lock()
	defer n.mu.Unlock()
	sub.waited--
	if sub.waited == 0 && n.open[ref] == sub {
		delete(n.open, ref)
	}
}

// wake closes the channel readers of the partition wait on, if there is one.
func (n *notifier) wake(ref domain.PartitionRef) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if sub, ok := n.open[ref]; ok {
		close(sub.ch)
		delete(n.open, ref)
	}
}
