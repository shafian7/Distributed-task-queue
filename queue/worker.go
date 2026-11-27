package queue

import "fmt"

// Handler performs a task's work. A nil return acks the task; an error nacks it.
type Handler func(Task) error

// ProcessOne claims a single task, runs h, and acks or nacks it.
// It returns ErrEmpty when there is nothing to do.
//
// This is the seam where the hard window lives: between h returning (side
// effect done) and Ack being durable. Phase 6 injects crashes exactly here.
func ProcessOne(q Queue, h Handler) error {
	c, err := q.Claim()
	if err != nil {
		return err
	}
	if herr := h(c.Task); herr != nil {
		if err := q.Nack(c.Lease); err != nil {
			return fmt.Errorf("handler failed (%v), nack failed: %w", herr, err)
		}
		return fmt.Errorf("task %s: %w", c.Task.ID, herr)
	}
	return q.Ack(c.Lease)
}
