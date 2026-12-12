// Package queue defines the task-queue contract shared by every backend
// (in-memory now, disk-backed and multi-worker in later phases).
//
// The API is claim/ack rather than pop: a task is never removed when it is
// handed out, only when the holder of a valid lease acknowledges it. That is
// what lets later phases redeliver work from crashed workers.
package queue

import (
	"errors"
	"time"
)

// TaskID uniquely identifies a task for its whole life, across retries.
type TaskID string

// Task is a unit of work as seen by a worker.
type Task struct {
	ID      TaskID
	Payload []byte
	// Attempts counts claims, including the current one. It is bumped at claim
	// time (not on failure) so that a worker crash mid-task still counts toward
	// the retry limit; otherwise a task that kills its worker would retry forever.
	Attempts   int
	EnqueuedAt time.Time
}

// Lease is proof that the caller currently owns a claimed task.
//
// Token is a fencing token: strictly increasing across all claims in a queue.
// Ack/Nack with a token that is no longer current fail with ErrLeaseLost, so a
// worker that lost its claim (double ack today; lease expiry in phase 3) cannot
// complete or requeue work that now belongs to someone else.
type Lease struct {
	TaskID TaskID
	Token  uint64
}

// Claimed is the result of a successful Claim.
type Claimed struct {
	Task  Task
	Lease Lease
}

// Stats is a point-in-time snapshot of queue state.
type Stats struct {
	Pending  int
	InFlight int
	Done     int
}

var (
	// ErrEmpty means no task is currently available to claim.
	ErrEmpty = errors.New("queue: no task available")
	// ErrLeaseLost means the lease is unknown, already used, or superseded.
	ErrLeaseLost = errors.New("queue: lease lost or invalid")
	// ErrClosed means the queue has been closed.
	ErrClosed = errors.New("queue: closed")
	// ErrPayloadTooLarge means the payload exceeds MaxPayload.
	ErrPayloadTooLarge = errors.New("queue: payload too large")
)

// MaxPayload is the largest payload any backend accepts. A fixed bound lets
// the log reader treat an absurd record length as damage rather than trying
// to allocate it.
const MaxPayload = 16 << 20

// Queue is the contract every backend implements. All methods are safe for
// concurrent use.
type Queue interface {
	// Enqueue adds a task and returns its ID. The payload is copied.
	Enqueue(payload []byte) (TaskID, error)
	// Claim hands out the oldest available task under a new lease, or ErrEmpty.
	Claim() (Claimed, error)
	// Ack marks the leased task done and removes it permanently.
	Ack(l Lease) error
	// Nack releases the leased task so it can be claimed again.
	Nack(l Lease) error
	// Stats returns a snapshot of queue counters.
	Stats() Stats
	// Close releases resources. Later calls return ErrClosed.
	Close() error
}
