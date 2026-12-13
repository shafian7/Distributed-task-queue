package queue

import (
	"fmt"
	"sort"
	"time"
)

// kind identifies a state transition. Values are part of the on-disk format:
// never renumber, only append.
type kind uint8

const (
	kindEnqueue kind = 1 // new task at tail of pending
	kindClaim   kind = 2 // due delayed tasks -> pending; head of pending -> in-flight under token
	kindAck     kind = 3 // in-flight -> done
	kindNack    kind = 4 // in-flight -> tail of pending, or delayed until a ready time
	kindRecover kind = 5 // every in-flight task -> pending; no longer written (leases now expire), still replayed

	// Compacted logs start with one snapshot, then one task record per live task.
	kindSnapshot kind = 6 // counters: seq=nextID, token=nextToken, done
	kindTask     kind = 7 // one live task: pending, delayed or in flight

	kindExtend kind = 8 // in-flight lease gets a new deadline
	kindExpire kind = 9 // in-flight lease passed its deadline -> like nack

	kindKey kind = 10 // compacted logs: one remembered enqueue idempotency key

	kindDead       kind = 11 // in-flight -> dead-letter queue (attempts exhausted)
	kindDeadTask   kind = 12 // compacted logs: one task in the dead-letter queue
	kindRequeue    kind = 13 // dead -> tail of pending, attempts reset
	kindDeleteDead kind = 14 // dead -> gone
)

// record is one state transition. Every mutation of a queue is expressed as a
// record and applied through state.apply, so replaying a sequence of records
// reproduces exactly the state the writer had.
//
// Field meaning depends on kind (the on-disk layout is fixed):
//
//	enqueue      seq=task sequence, at=EnqueuedAt, payload, key (optional)
//	claim        id, token, at=lease deadline, seq=claim time (delayed tasks
//	             ready by then join pending first; 0 in logs before delays)
//	ack          id, token
//	nack/expire  id, token, at=ready time (0 = tail of pending right away)
//	extend       id, token, at=new lease deadline
//	dead         id, token, at=time of death, seq=FailReason
//	snapshot     seq=nextID, token=nextToken, done
//	task         id, at=EnqueuedAt, attempts, payload; then either
//	             token=0, seq=0 (pending), token=0, seq=ready time (delayed),
//	             or token and seq=lease deadline (in flight)
//	key          key, seq=task sequence, at=EnqueuedAt
//	deadTask     id, at=EnqueuedAt, attempts, payload, seq=time of death,
//	             done=FailReason
//	requeue      id
//	deleteDead   id
//
// On disk, key travels in the id slot (enqueue and key records have no id of
// their own), so logs written before keys existed still read correctly.
// Times are unix nanoseconds taken from the queue's clock by the engine;
// every random choice (backoff jitter) is made by the engine and recorded,
// so replay never needs a clock or a random source.
type record struct {
	kind     kind
	id       TaskID
	seq      uint64
	token    uint64
	at       int64
	payload  []byte
	attempts uint32
	done     uint64
	key      string
}

// state is the deterministic core of a queue. It does no I/O, takes no locks
// and reads no clocks: every input arrives in a record.
type state struct {
	nextID    uint64
	nextToken uint64
	pending   []*Task          // FIFO, claimable now
	delayed   []waiting        // backing off; sorted by readyAt, ties in arrival order
	inFlight  map[TaskID]*held // claimed, not yet acked
	dead      map[TaskID]*deadEntry
	done      int
	// keys maps enqueue idempotency keys to the task they created. The state
	// keeps every key it is given; the engine decides when one has expired
	// (its dedup window), and compaction drops expired ones.
	keys map[string]keyEntry
}

type keyEntry struct {
	seq uint64 // the task's sequence number (its ID is taskIDFor(seq))
	at  int64  // when it was enqueued, unix nanos
}

type held struct {
	task     *Task
	token    uint64
	deadline int64 // unix nanos; the lease is dead at or after this instant
}

type waiting struct {
	task    *Task
	readyAt int64 // unix nanos; claimable at or after this instant
}

type deadEntry struct {
	task   *Task
	diedAt int64
	reason FailReason
}

func newState() *state {
	return &state{
		inFlight: make(map[TaskID]*held),
		dead:     make(map[TaskID]*deadEntry),
		keys:     make(map[string]keyEntry),
	}
}

func taskIDFor(seq uint64) TaskID { return TaskID(fmt.Sprintf("t-%08d", seq)) }

// checkLease reports whether l is the current lease on an in-flight task.
func (s *state) checkLease(l Lease) (*held, error) {
	h, ok := s.inFlight[l.TaskID]
	if !ok || h.token != l.Token {
		return nil, ErrLeaseLost
	}
	return h, nil
}

// readyDelayed reports how many delayed tasks are ready at now. Delayed is
// sorted, so they are a prefix.
func (s *state) readyDelayed(now int64) int {
	return sort.Search(len(s.delayed), func(i int) bool { return s.delayed[i].readyAt > now })
}

// head returns the task a claim at now would take: the head of pending, or,
// if pending is empty, the first delayed task ready by now.
func (s *state) head(now int64) *Task {
	if len(s.pending) > 0 {
		return s.pending[0]
	}
	if s.readyDelayed(now) > 0 {
		return s.delayed[0].task
	}
	return nil
}

// promote moves every delayed task ready at now to the tail of pending.
func (s *state) promote(now int64) {
	n := s.readyDelayed(now)
	for _, w := range s.delayed[:n] {
		s.pending = append(s.pending, w.task)
	}
	clear(s.delayed[:n]) // drop references
	s.delayed = s.delayed[n:]
}

// delay inserts t into delayed after every task with readyAt <= its own, so
// equal ready times keep arrival order.
func (s *state) delay(t *Task, readyAt int64) {
	i := sort.Search(len(s.delayed), func(i int) bool { return s.delayed[i].readyAt > readyAt })
	s.delayed = append(s.delayed, waiting{})
	copy(s.delayed[i+1:], s.delayed[i:])
	s.delayed[i] = waiting{task: t, readyAt: readyAt}
}

// requeue puts a task that failed back: at the tail of pending if readyAt is
// 0, otherwise into delayed.
func (s *state) requeue(t *Task, readyAt int64) {
	if readyAt == 0 {
		s.pending = append(s.pending, t)
	} else {
		s.delay(t, readyAt)
	}
}

// apply performs one transition. An error means the record does not fit the
// current state: a bug, or a log that belongs to some other state. apply
// validates before mutating, so a failed apply changes nothing.
func (s *state) apply(r record) error {
	switch r.kind {
	case kindEnqueue:
		if r.seq <= s.nextID {
			return fmt.Errorf("enqueue: seq %d not after %d", r.seq, s.nextID)
		}
		s.nextID = r.seq
		if r.key != "" {
			// Replaces an expired entry for the same key, if any.
			s.keys[r.key] = keyEntry{seq: r.seq, at: r.at}
		}
		s.pending = append(s.pending, &Task{
			ID:         taskIDFor(r.seq),
			Payload:    r.payload,
			EnqueuedAt: time.Unix(0, r.at).UTC(),
		})

	case kindClaim:
		// A claim always takes the head (after promoting due delayed tasks);
		// recording the ID lets replay verify it.
		now := int64(r.seq)
		if h := s.head(now); h == nil || h.ID != r.id {
			return fmt.Errorf("claim %s: not at head of pending", r.id)
		}
		if r.token <= s.nextToken {
			return fmt.Errorf("claim %s: token %d not after %d", r.id, r.token, s.nextToken)
		}
		s.promote(now)
		t := s.pending[0]
		s.pending[0] = nil // drop the reference so acked tasks can be collected
		s.pending = s.pending[1:]
		s.nextToken = r.token
		t.Attempts++
		s.inFlight[t.ID] = &held{task: t, token: r.token, deadline: r.at}

	case kindAck:
		if _, err := s.checkLease(Lease{TaskID: r.id, Token: r.token}); err != nil {
			return fmt.Errorf("ack %s: %w", r.id, err)
		}
		delete(s.inFlight, r.id)
		s.done++

	case kindNack, kindExpire:
		h, err := s.checkLease(Lease{TaskID: r.id, Token: r.token})
		if err != nil {
			return fmt.Errorf("%v %s: %w", r.kind, r.id, err)
		}
		if r.at < 0 {
			return fmt.Errorf("%v %s: negative ready time", r.kind, r.id)
		}
		delete(s.inFlight, r.id)
		s.requeue(h.task, r.at)

	case kindDead:
		h, err := s.checkLease(Lease{TaskID: r.id, Token: r.token})
		if err != nil {
			return fmt.Errorf("dead %s: %w", r.id, err)
		}
		if !FailReason(r.seq).valid() {
			return fmt.Errorf("dead %s: unknown reason %d", r.id, r.seq)
		}
		delete(s.inFlight, r.id)
		s.dead[r.id] = &deadEntry{task: h.task, diedAt: r.at, reason: FailReason(r.seq)}

	case kindRequeue:
		d, ok := s.dead[r.id]
		if !ok {
			return fmt.Errorf("requeue %s: not dead", r.id)
		}
		delete(s.dead, r.id)
		d.task.Attempts = 0 // a fresh set of tries
		s.pending = append(s.pending, d.task)

	case kindDeleteDead:
		if _, ok := s.dead[r.id]; !ok {
			return fmt.Errorf("delete %s: not dead", r.id)
		}
		delete(s.dead, r.id)

	case kindExtend:
		h, err := s.checkLease(Lease{TaskID: r.id, Token: r.token})
		if err != nil {
			return fmt.Errorf("extend %s: %w", r.id, err)
		}
		h.deadline = r.at

	case kindRecover:
		// The previous owner of every lease is gone. Requeue in token order (a
		// map has no order) so every replay rebuilds the same pending queue.
		// Attempts are kept: the dead process's claims still count.
		hs := make([]*held, 0, len(s.inFlight))
		for _, h := range s.inFlight {
			hs = append(hs, h)
		}
		sort.Slice(hs, func(i, j int) bool { return hs[i].token < hs[j].token })
		for _, h := range hs {
			s.pending = append(s.pending, h.task)
		}
		clear(s.inFlight)

	case kindSnapshot:
		if s.nextID != 0 || s.nextToken != 0 || s.done != 0 || len(s.pending) != 0 ||
			len(s.delayed) != 0 || len(s.inFlight) != 0 || len(s.dead) != 0 {
			return fmt.Errorf("snapshot: must be the first record of a log")
		}
		s.nextID, s.nextToken, s.done = r.seq, r.token, int(r.done)

	case kindTask, kindDeadTask:
		if r.id == "" {
			return fmt.Errorf("%v: empty id", r.kind)
		}
		if s.known(r.id) {
			return fmt.Errorf("%v %s: already leased or dead", r.kind, r.id)
		}
		if r.token > s.nextToken {
			return fmt.Errorf("task %s: token %d beyond snapshot's %d", r.id, r.token, s.nextToken)
		}
		t := &Task{
			ID:         r.id,
			Payload:    r.payload,
			Attempts:   int(r.attempts),
			EnqueuedAt: time.Unix(0, r.at).UTC(),
		}
		switch {
		case r.kind == kindDeadTask:
			if !FailReason(r.done).valid() {
				return fmt.Errorf("dead task %s: unknown reason %d", r.id, r.done)
			}
			s.dead[r.id] = &deadEntry{task: t, diedAt: int64(r.seq), reason: FailReason(r.done)}
		case r.token != 0:
			s.inFlight[r.id] = &held{task: t, token: r.token, deadline: int64(r.seq)}
		case r.seq == 0:
			s.pending = append(s.pending, t)
		default:
			// Snapshots list delayed tasks in order; anything else is damage.
			if n := len(s.delayed); n > 0 && s.delayed[n-1].readyAt > int64(r.seq) {
				return fmt.Errorf("task %s: delayed tasks out of order", r.id)
			}
			s.delayed = append(s.delayed, waiting{task: t, readyAt: int64(r.seq)})
		}

	case kindKey:
		if r.key == "" {
			return fmt.Errorf("key: empty key")
		}
		if r.seq == 0 || r.seq > s.nextID {
			return fmt.Errorf("key %q: seq %d outside snapshot's 1..%d", r.key, r.seq, s.nextID)
		}
		if _, dup := s.keys[r.key]; dup {
			return fmt.Errorf("key %q: recorded twice", r.key)
		}
		s.keys[r.key] = keyEntry{seq: r.seq, at: r.at}

	default:
		return fmt.Errorf("unknown record kind %d", r.kind)
	}
	return nil
}

// known reports whether a task with this ID is leased or dead. Pending and
// delayed tasks are not checked: a linear scan per snapshot record would make
// replaying a large snapshot quadratic.
func (s *state) known(id TaskID) bool {
	_, leased := s.inFlight[id]
	_, dead := s.dead[id]
	return leased || dead
}

// deadSorted returns the dead-letter queue ordered by time of death, then ID.
func (s *state) deadSorted() []*deadEntry {
	out := make([]*deadEntry, 0, len(s.dead))
	for _, d := range s.dead {
		out = append(out, d)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].diedAt != out[j].diedAt {
			return out[i].diedAt < out[j].diedAt
		}
		return out[i].task.ID < out[j].task.ID
	})
	return out
}

// pruneKeys forgets idempotency keys enqueued at or before cutoff.
func (s *state) pruneKeys(cutoff int64) {
	for k, e := range s.keys {
		if e.at <= cutoff {
			delete(s.keys, k)
		}
	}
}

// snapshot returns records that rebuild this state when applied to an empty
// one: the counters, then idempotency keys enqueued after keysAfter (unix
// nanos; older ones have expired) in task order, then pending tasks in queue
// order, delayed tasks in ready order, in-flight tasks in token order, and
// dead tasks in death order, so output is deterministic. Records share
// payload slices with the state; callers must not modify them.
func (s *state) snapshot(keysAfter int64) []record {
	recs := make([]record, 0, 1+len(s.keys)+len(s.pending)+len(s.delayed)+len(s.inFlight)+len(s.dead))
	recs = append(recs, record{kind: kindSnapshot, seq: s.nextID, token: s.nextToken, done: uint64(s.done)})
	keyRecs := make([]record, 0, len(s.keys))
	for k, e := range s.keys {
		if e.at > keysAfter {
			keyRecs = append(keyRecs, record{kind: kindKey, key: k, seq: e.seq, at: e.at})
		}
	}
	sort.Slice(keyRecs, func(i, j int) bool { return keyRecs[i].seq < keyRecs[j].seq })
	recs = append(recs, keyRecs...)
	taskRec := func(k kind, t *Task) record {
		return record{
			kind:     k,
			id:       t.ID,
			at:       t.EnqueuedAt.UnixNano(),
			attempts: uint32(t.Attempts),
			payload:  t.Payload,
		}
	}
	for _, t := range s.pending {
		recs = append(recs, taskRec(kindTask, t))
	}
	for _, w := range s.delayed {
		r := taskRec(kindTask, w.task)
		r.seq = uint64(w.readyAt)
		recs = append(recs, r)
	}
	hs := make([]*held, 0, len(s.inFlight))
	for _, h := range s.inFlight {
		hs = append(hs, h)
	}
	sort.Slice(hs, func(i, j int) bool { return hs[i].token < hs[j].token })
	for _, h := range hs {
		r := taskRec(kindTask, h.task)
		r.token, r.seq = h.token, uint64(h.deadline)
		recs = append(recs, r)
	}
	for _, d := range s.deadSorted() {
		r := taskRec(kindDeadTask, d.task)
		r.seq, r.done = uint64(d.diedAt), uint64(d.reason)
		recs = append(recs, r)
	}
	return recs
}

func (k kind) String() string {
	names := map[kind]string{
		kindEnqueue: "enqueue", kindClaim: "claim", kindAck: "ack", kindNack: "nack",
		kindRecover: "recover", kindSnapshot: "snapshot", kindTask: "task",
		kindExtend: "extend", kindExpire: "expire", kindKey: "key",
		kindDead: "dead", kindDeadTask: "deadTask", kindRequeue: "requeue", kindDeleteDead: "deleteDead",
	}
	if n, ok := names[k]; ok {
		return n
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}
