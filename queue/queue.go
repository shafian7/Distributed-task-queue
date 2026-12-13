// Package queue defines the task-queue contract shared by every backend:
// in-memory, disk-backed, and (via the broker) remote.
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
// Ack, Nack and Extend with a token that is no longer current fail with
// ErrLeaseLost, so a worker that lost its claim cannot complete or requeue
// work that now belongs to someone else.
//
// Deadline is when the lease dies, by the queue's clock. At or after it the
// lease is lost even if nobody else has claimed the task yet: a worker must
// finish or Extend in time.
//
// TTL is the lease's length when it was granted. A remote worker should time
// its renewals from TTL on its own clock, never by comparing its clock with
// Deadline: the two machines' clocks may disagree.
type Lease struct {
	TaskID   TaskID
	Token    uint64
	Deadline time.Time
	TTL      time.Duration
}

// Claimed is the result of a successful Claim.
type Claimed struct {
	Task  Task
	Lease Lease
}

// Stats is a point-in-time snapshot of queue state.
type Stats struct {
	Pending  int // claimable now
	Delayed  int // backing off after a failure, not yet claimable
	InFlight int
	Done     int
	Dead     int // in the dead-letter queue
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
	// ErrInvalidDuration means a lease duration was zero or negative.
	ErrInvalidDuration = errors.New("queue: lease duration must be positive")
	// ErrNotFound means no task in the dead-letter queue has that ID.
	ErrNotFound = errors.New("queue: no such dead task")
	// ErrInvalidKey means an idempotency key was empty or longer than MaxKeyLen.
	ErrInvalidKey = errors.New("queue: idempotency key must be 1 to 256 bytes")
)

// MaxKeyLen is the longest accepted enqueue idempotency key, in bytes.
const MaxKeyLen = 256

// MaxPayload is the largest payload any backend accepts. A fixed bound lets
// the log reader treat an absurd record length as damage rather than trying
// to allocate it.
const MaxPayload = 16 << 20

// Queue is the contract every backend implements. All methods are safe for
// concurrent use.
type Queue interface {
	// Enqueue adds a task and returns its ID. The payload is copied.
	Enqueue(payload []byte) (TaskID, error)
	// EnqueueIdempotent is Enqueue for producers that retry. The first call
	// with a key adds a task (created == true). Any later call with the same
	// key within the queue's dedup window returns that task's ID with
	// created == false and adds nothing, whatever state the task is in (even
	// done) and whatever payload is passed. So a producer whose Enqueue
	// response was lost can simply retry with the same key.
	EnqueueIdempotent(key string, payload []byte) (id TaskID, created bool, err error)
	// Claim hands out the oldest available task under a new lease lasting the
	// queue's visibility timeout, or ErrEmpty.
	Claim() (Claimed, error)
	// Ack marks the leased task done and removes it permanently.
	Ack(l Lease) error
	// Nack reports that the leased task failed. It is retried after the
	// queue's RetryPolicy backoff, or moved to the dead-letter queue if its
	// attempts are used up. An expired lease counts as a failure too.
	Nack(l Lease) error
	// Extend moves a live lease's deadline to now+d and returns the renewed
	// lease. The token is unchanged: it is still the same claim.
	Extend(l Lease, d time.Duration) (Lease, error)
	// Reap treats every expired lease as a failed attempt (retry after
	// backoff, or dead-letter) and reports how many it found. Claim reaps on
	// its own; Reap is for periodic housekeeping.
	Reap() (int, error)
	// Dead lists the dead-letter queue, oldest death first.
	Dead() ([]DeadTask, error)
	// Requeue moves a dead task back to the tail of the queue with its
	// attempts reset, e.g. after fixing whatever made it fail. ErrNotFound if
	// it is not in the dead-letter queue.
	Requeue(id TaskID) error
	// DeleteDead discards a dead task for good. ErrNotFound if it is not in
	// the dead-letter queue.
	DeleteDead(id TaskID) error
	// Stats returns a snapshot of queue counters.
	Stats() (Stats, error)
	// Close releases resources. Later calls return ErrClosed.
	Close() error
}
