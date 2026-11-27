package queue

import (
	"fmt"
	"sync"
	"time"
)

// Memory is an in-process Queue guarded by a single mutex. It is the reference
// implementation: later backends must pass the same contract tests.
type Memory struct {
	mu        sync.Mutex
	now       func() time.Time
	closed    bool
	nextID    uint64
	nextToken uint64

	pending  []*Task          // FIFO; Nack appends to the tail
	inFlight map[TaskID]*held // claimed, not yet acked
	done     int
}

type held struct {
	task  *Task
	token uint64
}

var _ Queue = (*Memory)(nil)

// NewMemory returns an empty in-memory queue.
func NewMemory() *Memory {
	return &Memory{now: time.Now, inFlight: make(map[TaskID]*held)}
}

func (m *Memory) Enqueue(payload []byte) (TaskID, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return "", ErrClosed
	}
	m.nextID++
	t := &Task{
		ID:         TaskID(fmt.Sprintf("t-%08d", m.nextID)),
		Payload:    append([]byte(nil), payload...),
		EnqueuedAt: m.now(),
	}
	m.pending = append(m.pending, t)
	return t.ID, nil
}

func (m *Memory) Claim() (Claimed, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return Claimed{}, ErrClosed
	}
	if len(m.pending) == 0 {
		return Claimed{}, ErrEmpty
	}
	t := m.pending[0]
	m.pending[0] = nil // drop the reference so acked tasks can be collected
	m.pending = m.pending[1:]

	t.Attempts++
	m.nextToken++
	m.inFlight[t.ID] = &held{task: t, token: m.nextToken}

	out := *t
	out.Payload = append([]byte(nil), t.Payload...) // caller can't mutate our copy
	return Claimed{Task: out, Lease: Lease{TaskID: t.ID, Token: m.nextToken}}, nil
}

func (m *Memory) Ack(l Lease) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	if _, err := m.checkLease(l); err != nil {
		return err
	}
	delete(m.inFlight, l.TaskID)
	m.done++
	return nil
}

func (m *Memory) Nack(l Lease) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	h, err := m.checkLease(l)
	if err != nil {
		return err
	}
	delete(m.inFlight, l.TaskID)
	m.pending = append(m.pending, h.task)
	return nil
}

// checkLease must be called with mu held.
func (m *Memory) checkLease(l Lease) (*held, error) {
	h, ok := m.inFlight[l.TaskID]
	if !ok || h.token != l.Token {
		return nil, ErrLeaseLost
	}
	return h, nil
}

func (m *Memory) Stats() Stats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Stats{Pending: len(m.pending), InFlight: len(m.inFlight), Done: m.done}
}

func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	m.closed = true
	return nil
}
