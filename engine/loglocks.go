package engine

import (
	"sync"

	"github.com/riverpondlabs/riverstream/domain"
)

// logLocks serializes a fetch's planning of a partition against a rewrite of
// its log. A read takes its partition's lock for reading before it registers
// its hold, and keeps it until it has worked out what it has to give.
// Retention, compaction and DeleteRecords take the same lock for writing
// around the question where the lowest hold is and the work that answers it.
// So either the rewrite finds the hold and stops before it, or the rewrite is
// done before the read plans, and the read plans over the log as it is. A
// hold registered between two windows of a compaction is seen by the next
// window's question, as the lock is taken again for each.
//
// The lock is not held while the records are given out: the hold does that,
// and a read that has planned its records is out of a later rewrite's way.
type logLocks struct {
	mu   sync.Mutex
	held map[domain.PartitionRef]*logLock
}

// logLock is one partition's lock, with how many calls hold it or wait for
// it.
type logLock struct {
	mu sync.RWMutex
	by int
}

// read holds a partition's lock for reading, and returns what lets it go. It
// is safe to let go more than once.
func (l *logLocks) read(ref domain.PartitionRef) func() {
	return l.take(ref, false)
}

// write holds a partition's lock for writing, and returns what lets it go. It
// is safe to let go more than once.
func (l *logLocks) write(ref domain.PartitionRef) func() {
	return l.take(ref, true)
}

func (l *logLocks) take(ref domain.PartitionRef, write bool) func() {
	l.mu.Lock()
	if l.held == nil {
		l.held = map[domain.PartitionRef]*logLock{}
	}
	lock, ok := l.held[ref]
	if !ok {
		lock = &logLock{}
		l.held[ref] = lock
	}
	lock.by++
	l.mu.Unlock()

	if write {
		lock.mu.Lock()
	} else {
		lock.mu.RLock()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			if write {
				lock.mu.Unlock()
			} else {
				lock.mu.RUnlock()
			}
			l.mu.Lock()
			lock.by--
			if lock.by == 0 {
				// The last one done with it takes it out of the table:
				// a partition is kept for no longer than it is asked
				// for.
				delete(l.held, ref)
			}
			l.mu.Unlock()
		})
	}
}

// taken is how many partitions are locked right now. It is for a test.
func (l *logLocks) taken() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.held)
}
