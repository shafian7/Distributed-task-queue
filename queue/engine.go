package queue

import (
	"fmt"
	"sort"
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
	mu         sync.Mutex
	now        func() time.Time
	visibility time.Duration
	dedup      time.Duration
	st         *state
	sink       sink // nil for a purely in-memory queue
	closed     bool
	broken     error // set when the sink fails; the queue then refuses all work
}

func newEngine(st *state, s sink, opts ...Option) *engine {
	c := newConfig(opts)
	return &engine{now: c.now, visibility: c.visibility, dedup: c.dedupWindow, st: st, sink: s}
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
	id, _, err := e.enqueue("", payload)
	return id, err
}

func (e *engine) EnqueueIdempotent(key string, payload []byte) (TaskID, bool, error) {
	if len(key) == 0 || len(key) > MaxKeyLen {
		return "", false, ErrInvalidKey
	}
	return e.enqueue(key, payload)
}

func (e *engine) enqueue(key string, payload []byte) (TaskID, bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return "", false, err
	}
	if len(payload) > MaxPayload {
		return "", false, ErrPayloadTooLarge
	}
	now := e.now().UnixNano()
	if key != "" {
		// Like a lease, a key is dead at the instant its window ends.
		if k, ok := e.st.keys[key]; ok && now < k.at+int64(e.dedup) {
			return taskIDFor(k.seq), false, nil
		}
	}
	seq := e.st.nextID + 1
	err := e.commit(record{
		kind:    kindEnqueue,
		seq:     seq,
		at:      now,
		payload: append([]byte(nil), payload...),
		key:     key,
	})
	if err != nil {
		return "", false, err
	}
	return taskIDFor(seq), true, nil
}

// keyCutoffLocked is the enqueue time at or before which keys have expired.
func (e *engine) keyCutoffLocked() int64 {
	return e.now().UnixNano() - int64(e.dedup)
}

func (e *engine) Claim() (Claimed, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return Claimed{}, err
	}
	now := e.now()
	if _, err := e.reapLocked(now); err != nil {
		return Claimed{}, err
	}
	if len(e.st.pending) == 0 {
		return Claimed{}, ErrEmpty
	}
	head := e.st.pending[0]
	token := e.st.nextToken + 1
	deadline := now.Add(e.visibility)
	if err := e.commit(record{kind: kindClaim, id: head.ID, token: token, at: deadline.UnixNano()}); err != nil {
		return Claimed{}, err
	}
	out := *head
	out.Payload = append([]byte(nil), head.Payload...) // caller can't mutate our copy
	return Claimed{Task: out, Lease: Lease{TaskID: head.ID, Token: token, Deadline: deadline, TTL: e.visibility}}, nil
}

func (e *engine) Ack(l Lease) error  { return e.release(kindAck, l) }
func (e *engine) Nack(l Lease) error { return e.release(kindNack, l) }

func (e *engine) release(k kind, l Lease) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return err
	}
	if _, err := e.liveLeaseLocked(l, e.now()); err != nil {
		return err
	}
	return e.commit(record{kind: k, id: l.TaskID, token: l.Token})
}

func (e *engine) Extend(l Lease, d time.Duration) (Lease, error) {
	if d <= 0 {
		return Lease{}, ErrInvalidDuration
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return Lease{}, err
	}
	now := e.now()
	if _, err := e.liveLeaseLocked(l, now); err != nil {
		return Lease{}, err
	}
	deadline := now.Add(d)
	if err := e.commit(record{kind: kindExtend, id: l.TaskID, token: l.Token, at: deadline.UnixNano()}); err != nil {
		return Lease{}, err
	}
	l.Deadline, l.TTL = deadline, d
	return l, nil
}

func (e *engine) Reap() (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return 0, err
	}
	return e.reapLocked(e.now())
}

// liveLeaseLocked checks that l is the current lease and has not expired. An
// expired lease is reaped on the spot, so its task becomes claimable at once.
// Must be called with mu held.
func (e *engine) liveLeaseLocked(l Lease, now time.Time) (*held, error) {
	h, err := e.st.checkLease(l)
	if err != nil {
		return nil, err
	}
	if now.UnixNano() >= h.deadline {
		if err := e.commit(record{kind: kindExpire, id: l.TaskID, token: l.Token}); err != nil {
			return nil, err
		}
		return nil, ErrLeaseLost
	}
	return h, nil
}

// reapLocked expires every lease whose deadline has passed, in token order so
// the resulting pending order is deterministic. Must be called with mu held.
//
// This scans all in-flight tasks; fine at this scale, and a deadline heap is
// the upgrade if the benchmark says otherwise.
func (e *engine) reapLocked(now time.Time) (int, error) {
	var expired []*held
	for _, h := range e.st.inFlight {
		if now.UnixNano() >= h.deadline {
			expired = append(expired, h)
		}
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i].token < expired[j].token })
	for i, h := range expired {
		if err := e.commit(record{kind: kindExpire, id: h.task.ID, token: h.token}); err != nil {
			return i, err
		}
	}
	return len(expired), nil
}

func (e *engine) Stats() (Stats, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return Stats{}, ErrClosed
	}
	return Stats{Pending: len(e.st.pending), InFlight: len(e.st.inFlight), Done: e.st.done}, nil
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
