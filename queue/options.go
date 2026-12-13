package queue

import "time"

// DefaultVisibilityTimeout is how long a claim lasts unless extended.
const DefaultVisibilityTimeout = 30 * time.Second

// DefaultDedupWindow is how long an enqueue idempotency key is remembered.
const DefaultDedupWindow = time.Hour

// Option configures a queue.
type Option func(*config)

type config struct {
	now         func() time.Time
	visibility  time.Duration
	dedupWindow time.Duration
	retry       RetryPolicy
}

func newConfig(opts []Option) config {
	c := config{now: time.Now, visibility: DefaultVisibilityTimeout, dedupWindow: DefaultDedupWindow}
	for _, o := range opts {
		o(&c)
	}
	return c
}

// WithVisibilityTimeout sets how long a claimed task stays invisible to other
// claimers. A worker that neither acks nor extends within it loses the task.
func WithVisibilityTimeout(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.visibility = d
		}
	}
}

// WithClock replaces the queue's clock. Lease deadlines are decided only by
// this clock, never by the worker's. Tests use it to move time by hand.
func WithClock(now func() time.Time) Option {
	return func(c *config) {
		if now != nil {
			c.now = now
		}
	}
}

// WithDedupWindow sets how long EnqueueIdempotent remembers a key, measured
// from the first enqueue. A retry after the window creates a new task, so it
// must comfortably exceed how long producers keep retrying. Keys are kept in
// memory and in the log; compaction drops expired ones.
func WithDedupWindow(d time.Duration) Option {
	return func(c *config) {
		if d > 0 {
			c.dedupWindow = d
		}
	}
}

// WithRetryPolicy sets backoff and the dead-letter limit for failed attempts
// (see RetryPolicy). An invalid policy panics: it is a programming error.
func WithRetryPolicy(p RetryPolicy) Option {
	if err := p.Validate(); err != nil {
		panic(err)
	}
	return func(c *config) { c.retry = p }
}
