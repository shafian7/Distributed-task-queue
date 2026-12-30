// Package group implements group commit's queueing: callers that arrive while
// one batch is being committed form the next batch, so they can share a
// single fsync.
package group

import "sync"

// Group collects concurrent operations into rounds. The first caller of a
// round leads it: it waits for the lock, closes the round to newcomers, and
// runs every operation in it. The others just wait.
//
// Nothing waits on a timer. A lone caller runs at once, alone, and batches
// grow only because the lock is busy.
type Group[T any] struct {
	mu  sync.Mutex
	cur *round[T] // the round still accepting operations, or nil
}

type round[T any] struct {
	ops  []T
	done chan struct{}
}

// Do adds op to the current round and returns once run has finished with it.
// run is called by one member of the round, with lock held, and gets the
// round's operations in arrival order. It must leave each op's outcome inside
// the op, including if it panics: the panic continues in the leader, and the
// other callers return normally.
func (g *Group[T]) Do(lock sync.Locker, op T, run func(ops []T)) {
	g.mu.Lock()
	r := g.cur
	leader := r == nil
	if leader {
		r = &round[T]{done: make(chan struct{})}
		g.cur = r
	}
	r.ops = append(r.ops, op)
	g.mu.Unlock()

	if !leader {
		<-r.done
		return
	}
	defer close(r.done)
	lock.Lock()
	defer lock.Unlock()
	g.mu.Lock()
	g.cur = nil // later arrivals start the next round
	g.mu.Unlock()
	run(r.ops)
}

// Waiting reports how many operations the current round holds. For tests.
func (g *Group[T]) Waiting() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cur == nil {
		return 0
	}
	return len(g.cur.ops)
}
