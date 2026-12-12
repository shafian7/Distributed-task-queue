package queue

import (
	"fmt"
	"sync"
	"time"
)

// sink receives each record before it is applied. A durable sink must not
// return until the record would survive a crash.
type sink interface {
	append(r record) error
	close() error
}

// engine implements Queue on top of state. Each operation decides on a
// record, hands it to the sink, and applies it only after the sink accepts.
// The in-memory state therefore never runs ahead of what is durable.
type engine struct {
	mu     sync.Mutex
	now    func() time.Time
	st     *state
	sink   sink // nil for a purely in-memory queue
	closed bool
	broken error // set when the sink fails; the queue then refuses all work
}

func newEngine(st *state, s sink) *engine {
	return &engine{now: time.Now, st: st, sink: s}
}

// commit must be called with mu held.
func (e *engine) commit(r record) error {
	if e.sink != nil {
		if err := e.sink.append(r); err != nil {
			// Fail-stop: after a failed write or fsync we no longer know what is
			// on disk, so the only safe recovery is to reopen and replay.
			e.broken = fmt.Errorf("queue: storage failed, reopen required: %w", err)
			return e.broken
		}
	}
	if err := e.st.apply(r); err != nil {
		// The record was built from current state, so this is a bug.
		panic(fmt.Sprintf("queue: invariant violated: %v", err))
	}
	return nil
}

// usable must be called with mu held.
func (e *engine) usable() error {
	if e.closed {
		return ErrClosed
	}
	return e.broken
}

func (e *engine) Enqueue(payload []byte) (TaskID, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return "", err
	}
	if len(payload) > MaxPayload {
		return "", ErrPayloadTooLarge
	}
	seq := e.st.nextID + 1
	err := e.commit(record{
		kind:    kindEnqueue,
		seq:     seq,
		at:      e.now().UnixNano(),
		payload: append([]byte(nil), payload...),
	})
	if err != nil {
		return "", err
	}
	return taskIDFor(seq), nil
}

func (e *engine) Claim() (Claimed, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return Claimed{}, err
	}
	if len(e.st.pending) == 0 {
		return Claimed{}, ErrEmpty
	}
	head := e.st.pending[0]
	token := e.st.nextToken + 1
	if err := e.commit(record{kind: kindClaim, id: head.ID, token: token}); err != nil {
		return Claimed{}, err
	}
	out := *head
	out.Payload = append([]byte(nil), head.Payload...) // caller can't mutate our copy
	return Claimed{Task: out, Lease: Lease{TaskID: head.ID, Token: token}}, nil
}

func (e *engine) Ack(l Lease) error  { return e.release(kindAck, l) }
func (e *engine) Nack(l Lease) error { return e.release(kindNack, l) }

func (e *engine) release(k kind, l Lease) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return err
	}
	if _, err := e.st.checkLease(l); err != nil {
		return err
	}
	return e.commit(record{kind: k, id: l.TaskID, token: l.Token})
}

func (e *engine) Stats() Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	return Stats{Pending: len(e.st.pending), InFlight: len(e.st.inFlight), Done: e.st.done}
}

func (e *engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrClosed
	}
	e.closed = true
	if e.sink != nil {
		return e.sink.close()
	}
	return nil
}
