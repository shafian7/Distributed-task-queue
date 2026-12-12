package queue

import "time"

// DefaultVisibilityTimeout is how long a claim lasts unless extended.
const DefaultVisibilityTimeout = 30 * time.Second

// Option configures a queue.
type Option func(*config)

type config struct {
	now        func() time.Time
	visibility time.Duration
}

func newConfig(opts []Option) config {
	c := config{now: time.Now, visibility: DefaultVisibilityTimeout}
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
