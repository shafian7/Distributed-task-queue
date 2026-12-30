package queue

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"

	"dtq/internal/group"
)

// sink receives each record before it is applied. append only buffers;
// flush must not return until everything appended would survive a crash.
type sink interface {
	append(r record) error
	flush() error
	close() error
}

// engine implements Queue on top of state, with group commit.
//
// Operations that arrive together run as one batch under mu: each decides on
// its records, hands them to the sink and applies them, so later operations
// in the batch see earlier ones. Then one flush makes the whole batch durable,
// and only after that is mu released and any caller answered. So while state
// may run ahead of the disk inside a batch, nobody can observe that: whoever
// holds mu outside a batch sees only durable state. Results that wrote
// nothing (ErrEmpty, a deduplicated key) wait for the flush too, because they
// may rest on a record in the same batch.
type engine struct {
	mu         sync.Mutex
	group      group.Group[*op]
	unflushed  bool // records appended since the last flush; guarded by mu
	now        func() time.Time
	visibility time.Duration
	dedup      time.Duration
	retry      RetryPolicy
	rng        *rand.Rand // jitter; guarded by mu
	st         *state
	sink       sink // nil for a purely in-memory queue
	closed     bool
	broken     error // set when the sink fails; the queue then refuses all work
}

func newEngine(st *state, s sink, opts ...Option) *engine {
	c := newConfig(opts)
	return &engine{
		now: c.now, visibility: c.visibility, dedup: c.dedupWindow, retry: c.retry,
		rng: rand.New(rand.NewSource(time.Now().UnixNano())),
		st:  st, sink: s,
	}
}

// op is one operation in a batch.
type op struct {
	fn  func() error
	err error
}

// do runs fn with mu held, in a batch with whatever else is waiting, and
// returns once its effects are durable. If it returns an error, fn may or may
// not have run and callers must discard anything fn produced.
func (e *engine) do(fn func() error) error {
	o := &op{fn: fn}
	e.group.Do(&e.mu, o, e.runBatch)
	return o.err
}

// runBatch must be called with mu held.
func (e *engine) runBatch(ops []*op) {
	healthy := e.broken == nil
	finished := false
	defer func() {
		if !finished && e.broken == nil { // panicking: state is suspect
			e.broken = errors.New("queue: internal error, reopen required")
		}
		if healthy && e.broken != nil {
			// The batch did not become durable, so no answer that came out of
			// it can be trusted, including those of read-only operations.
			for _, o := range ops {
				o.err = e.broken
			}
		}
	}()
	for _, o := range ops {
		if o.err = e.usable(); o.err == nil {
			o.err = o.fn()
		}
	}
	if e.unflushed && e.broken == nil {
		if err := e.sink.flush(); err != nil {
			e.fail(err)
		}
		e.unflushed = false
	}
	finished = true
}

// fail stops the queue: after a failed write or fsync we no longer know what
// is on disk, so the only safe recovery is to reopen and replay.
func (e *engine) fail(err error) {
	e.broken = fmt.Errorf("queue: storage failed, reopen required: %w", err)
}

// commit hands r to the sink and applies it. The record is durable only once
// the batch is flushed. It must be called from a function run by do.
func (e *engine) commit(r record) error {
	if e.sink != nil {
		if err := e.sink.append(r); err != nil {
			e.fail(err)
			return e.broken
		}
		e.unflushed = true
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
	var id TaskID
	var created bool
	err := e.do(func() error {
		if len(payload) > MaxPayload {
			return ErrPayloadTooLarge
		}
		now := e.now().UnixNano()
		if key != "" {
			// Like a lease, a key is dead at the instant its window ends.
			if k, ok := e.st.keys[key]; ok && now < k.at+int64(e.dedup) {
				id = taskIDFor(k.seq)
				return nil
			}
		}
		seq := e.st.nextID + 1
		id, created = taskIDFor(seq), true
		return e.commit(record{
			kind:    kindEnqueue,
			seq:     seq,
			at:      now,
			payload: append([]byte(nil), payload...),
			key:     key,
		})
	})
	if err != nil {
		return "", false, err
	}
	return id, created, nil
}

// keyCutoffLocked is the enqueue time at or before which keys have expired.
func (e *engine) keyCutoffLocked() int64 {
	return e.now().UnixNano() - int64(e.dedup)
}

func (e *engine) Claim() (Claimed, error) {
	var c Claimed
	err := e.do(func() error {
		now := e.now()
		if _, err := e.reapLocked(now); err != nil {
			return err
		}
		head := e.st.head(now.UnixNano())
		if head == nil {
			return ErrEmpty
		}
		token := e.st.nextToken + 1
		deadline := now.Add(e.visibility)
		if err := e.commit(record{kind: kindClaim, id: head.ID, token: token, at: deadline.UnixNano(), seq: uint64(now.UnixNano())}); err != nil {
			return err
		}
		out := *head
		out.Payload = append([]byte(nil), head.Payload...) // caller can't mutate our copy
		c = Claimed{Task: out, Lease: Lease{TaskID: head.ID, Token: token, Deadline: deadline, TTL: e.visibility}}
		return nil
	})
	if err != nil {
		return Claimed{}, err
	}
	return c, nil
}

func (e *engine) Ack(l Lease) error {
	return e.do(func() error {
		if _, err := e.liveLeaseLocked(l, e.now()); err != nil {
			return err
		}
		return e.commit(record{kind: kindAck, id: l.TaskID, token: l.Token})
	})
}

func (e *engine) Nack(l Lease) error {
	return e.do(func() error {
		now := e.now()
		h, err := e.liveLeaseLocked(l, now)
		if err != nil {
			return err
		}
		return e.failLocked(h, FailNacked, now)
	})
}

// failLocked ends a failed attempt: back off and retry, or dead-letter the
// task if its attempts are used up. The decision (including jitter) is made
// here and written into the record, so replay reproduces it exactly.
// Must be called with mu held.
func (e *engine) failLocked(h *held, reason FailReason, now time.Time) error {
	if e.retry.exhausted(h.task.Attempts) {
		return e.commit(record{kind: kindDead, id: h.task.ID, token: h.token, at: now.UnixNano(), seq: uint64(reason)})
	}
	k := kindNack
	if reason == FailLeaseExpired {
		k = kindExpire
	}
	var readyAt int64 // 0: straight back to the tail of the queue
	if d := e.backoffLocked(h.task.Attempts); d > 0 {
		readyAt = now.Add(d).UnixNano()
	}
	return e.commit(record{kind: k, id: h.task.ID, token: h.token, at: readyAt})
}

// backoffLocked is the policy's backoff for attempt with jitter applied.
func (e *engine) backoffLocked(attempt int) time.Duration {
	d := e.retry.Backoff(attempt)
	if d <= 0 || e.retry.Jitter == 0 {
		return d
	}
	spread := time.Duration(float64(d) * e.retry.Jitter)
	return d - spread + time.Duration(e.rng.Int63n(int64(spread)+1))
}

func (e *engine) Dead() ([]DeadTask, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return nil, err
	}
	ds := e.st.deadSorted()
	out := make([]DeadTask, len(ds))
	for i, d := range ds {
		t := *d.task
		t.Payload = append([]byte(nil), d.task.Payload...)
		out[i] = DeadTask{Task: t, DiedAt: time.Unix(0, d.diedAt).UTC(), Reason: d.reason}
	}
	return out, nil
}

func (e *engine) Requeue(id TaskID) error    { return e.deadOp(kindRequeue, id) }
func (e *engine) DeleteDead(id TaskID) error { return e.deadOp(kindDeleteDead, id) }

func (e *engine) deadOp(k kind, id TaskID) error {
	return e.do(func() error {
		if _, ok := e.st.dead[id]; !ok {
			return ErrNotFound
		}
		return e.commit(record{kind: k, id: id})
	})
}

func (e *engine) Extend(l Lease, d time.Duration) (Lease, error) {
	if d <= 0 {
		return Lease{}, ErrInvalidDuration
	}
	err := e.do(func() error {
		now := e.now()
		if _, err := e.liveLeaseLocked(l, now); err != nil {
			return err
		}
		l.Deadline, l.TTL = now.Add(d), d
		return e.commit(record{kind: kindExtend, id: l.TaskID, token: l.Token, at: l.Deadline.UnixNano()})
	})
	if err != nil {
		return Lease{}, err
	}
	return l, nil
}

func (e *engine) Reap() (int, error) {
	n := 0
	err := e.do(func() (err error) {
		n, err = e.reapLocked(e.now())
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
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
		if err := e.failLocked(h, FailLeaseExpired, now); err != nil {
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
		if err := e.failLocked(h, FailLeaseExpired, now); err != nil {
			return i, err
		}
	}
	return len(expired), nil
}

func (e *engine) Stats() (Stats, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	// Not from a broken queue: its state may be ahead of the disk.
	if err := e.usable(); err != nil {
		return Stats{}, err
	}
	// Delayed tasks whose wait is over count as pending: they join the queue
	// on the next claim.
	ready := e.st.readyDelayed(e.now().UnixNano())
	return Stats{
		Pending:  len(e.st.pending) + ready,
		Delayed:  len(e.st.delayed) - ready,
		InFlight: len(e.st.inFlight),
		Done:     e.st.done,
		Dead:     len(e.st.dead),
	}, nil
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
