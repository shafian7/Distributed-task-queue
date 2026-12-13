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
	kindClaim   kind = 2 // head of pending -> in-flight under token
	kindAck     kind = 3 // in-flight -> done
	kindNack    kind = 4 // in-flight -> tail of pending
	kindRecover kind = 5 // every in-flight task -> pending; no longer written (leases now expire), still replayed

	// Compacted logs start with one snapshot, then one task record per live task.
	kindSnapshot kind = 6 // counters: seq=nextID, token=nextToken, done
	kindTask     kind = 7 // one live task; token 0 = pending, else in flight under token

	kindExtend kind = 8 // in-flight lease gets a new deadline
	kindExpire kind = 9 // in-flight lease passed its deadline -> tail of pending

	kindKey kind = 10 // compacted logs: one remembered enqueue idempotency key
)

// record is one state transition. Every mutation of a queue is expressed as a
// record and applied through state.apply, so replaying a sequence of records
// reproduces exactly the state the writer had.
//
// Field meaning depends on kind (the on-disk layout is fixed):
//
//	enqueue   seq=task sequence, at=EnqueuedAt, payload, key (optional)
//	claim     id, token, at=lease deadline
//	ack/nack  id, token
//	extend    id, token, at=new lease deadline
//	expire    id, token
//	snapshot  seq=nextID, token=nextToken, done
//	task      id, at=EnqueuedAt, attempts, payload; if in flight: token and
//	          seq=lease deadline
//	key       key, seq=task sequence, at=EnqueuedAt
//
// On disk, key travels in the id slot (enqueue and key records have no id of
// their own), so logs written before keys existed still read correctly.
// Times are unix nanoseconds taken from the queue's clock by the engine.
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
	pending   []*Task          // FIFO
	inFlight  map[TaskID]*held // claimed, not yet acked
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

func newState() *state {
	return &state{inFlight: make(map[TaskID]*held), keys: make(map[string]keyEntry)}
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
		// A claim always takes the head; recording the ID lets replay verify it.
		if len(s.pending) == 0 || s.pending[0].ID != r.id {
			return fmt.Errorf("claim %s: not at head of pending", r.id)
		}
		if r.token <= s.nextToken {
			return fmt.Errorf("claim %s: token %d not after %d", r.id, r.token, s.nextToken)
		}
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
		delete(s.inFlight, r.id)
		s.pending = append(s.pending, h.task)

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
		if s.nextID != 0 || s.nextToken != 0 || s.done != 0 || len(s.pending) != 0 || len(s.inFlight) != 0 {
			return fmt.Errorf("snapshot: must be the first record of a log")
		}
		s.nextID, s.nextToken, s.done = r.seq, r.token, int(r.done)

	case kindTask:
		if r.id == "" {
			return fmt.Errorf("task: empty id")
		}
		if _, dup := s.inFlight[r.id]; dup {
			return fmt.Errorf("task %s: already in flight", r.id)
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
		if r.token == 0 {
			s.pending = append(s.pending, t)
		} else {
			s.inFlight[r.id] = &held{task: t, token: r.token, deadline: int64(r.seq)}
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
// order, then in-flight tasks with their lease tokens (in token order, so
// output is deterministic). Records share payload slices with the state;
// callers must not modify them.
func (s *state) snapshot(keysAfter int64) []record {
	recs := make([]record, 0, 1+len(s.keys)+len(s.pending)+len(s.inFlight))
	recs = append(recs, record{kind: kindSnapshot, seq: s.nextID, token: s.nextToken, done: uint64(s.done)})
	keyRecs := make([]record, 0, len(s.keys))
	for k, e := range s.keys {
		if e.at > keysAfter {
			keyRecs = append(keyRecs, record{kind: kindKey, key: k, seq: e.seq, at: e.at})
		}
	}
	sort.Slice(keyRecs, func(i, j int) bool { return keyRecs[i].seq < keyRecs[j].seq })
	recs = append(recs, keyRecs...)
	taskRec := func(t *Task, token uint64, deadline int64) record {
		return record{
			kind:     kindTask,
			id:       t.ID,
			seq:      uint64(deadline),
			token:    token,
			at:       t.EnqueuedAt.UnixNano(),
			attempts: uint32(t.Attempts),
			payload:  t.Payload,
		}
	}
	for _, t := range s.pending {
		recs = append(recs, taskRec(t, 0, 0))
	}
	hs := make([]*held, 0, len(s.inFlight))
	for _, h := range s.inFlight {
		hs = append(hs, h)
	}
	sort.Slice(hs, func(i, j int) bool { return hs[i].token < hs[j].token })
	for _, h := range hs {
		recs = append(recs, taskRec(h.task, h.token, h.deadline))
	}
	return recs
}

func (k kind) String() string {
	names := map[kind]string{
		kindEnqueue: "enqueue", kindClaim: "claim", kindAck: "ack", kindNack: "nack",
		kindRecover: "recover", kindSnapshot: "snapshot", kindTask: "task",
		kindExtend: "extend", kindExpire: "expire", kindKey: "key",
	}
	if n, ok := names[k]; ok {
		return n
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}
