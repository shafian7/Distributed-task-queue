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
	kindRecover kind = 5 // every in-flight task -> tail of pending, in token order
)

// record is one state transition. Every mutation of a queue is expressed as a
// record and applied through state.apply, so replaying a sequence of records
// reproduces exactly the state the writer had.
type record struct {
	kind    kind
	id      TaskID
	seq     uint64 // enqueue: task sequence number
	token   uint64 // claim/ack/nack: lease token
	at      int64  // enqueue: EnqueuedAt in unix nanos
	payload []byte // enqueue

	// Reserved for compacted logs (snapshot/task records). Present now so the
	// on-disk format does not change when compaction lands.
	attempts uint32
	done     uint64
}

// state is the deterministic core of a queue. It does no I/O, takes no locks
// and reads no clocks: every input arrives in a record.
type state struct {
	nextID    uint64
	nextToken uint64
	pending   []*Task          // FIFO
	inFlight  map[TaskID]*held // claimed, not yet acked
	done      int
}

type held struct {
	task  *Task
	token uint64
}

func newState() *state {
	return &state{inFlight: make(map[TaskID]*held)}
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
		s.inFlight[t.ID] = &held{task: t, token: r.token}

	case kindAck:
		if _, err := s.checkLease(Lease{TaskID: r.id, Token: r.token}); err != nil {
			return fmt.Errorf("ack %s: %w", r.id, err)
		}
		delete(s.inFlight, r.id)
		s.done++

	case kindNack:
		h, err := s.checkLease(Lease{TaskID: r.id, Token: r.token})
		if err != nil {
			return fmt.Errorf("nack %s: %w", r.id, err)
		}
		delete(s.inFlight, r.id)
		s.pending = append(s.pending, h.task)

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

	default:
		return fmt.Errorf("unknown record kind %d", r.kind)
	}
	return nil
}
