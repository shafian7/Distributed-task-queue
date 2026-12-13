package queue

import (
	"fmt"
	"time"
)

// RetryPolicy decides what happens when an attempt fails: the worker nacks,
// or its lease expires because it crashed or hung.
//
// A failed task waits BaseDelay·2^(attempt−1), capped at MaxDelay, before it
// can be claimed again. Once a task has been claimed MaxAttempts times, the
// next failure sends it to the dead-letter queue instead. Attempts are
// counted at claim time, so a task that crashes its worker every time still
// ends up there.
//
// The zero policy retries immediately and forever, which is the behavior of a
// queue built without WithRetryPolicy.
type RetryPolicy struct {
	// MaxAttempts is how many claims a task gets. 0 means no limit.
	MaxAttempts int
	// BaseDelay is the wait after the first failed attempt. 0 means retry
	// immediately (no backoff).
	BaseDelay time.Duration
	// MaxDelay caps the wait. 0 means no cap.
	MaxDelay time.Duration
	// Jitter in [0, 1] randomizes each wait to between (1−Jitter) and 1 times
	// the computed backoff, so tasks that failed together (say, while a
	// dependency was down) don't all retry in the same instant.
	Jitter float64
}

// Validate reports whether p is usable.
func (p RetryPolicy) Validate() error {
	switch {
	case p.MaxAttempts < 0:
		return fmt.Errorf("retry policy: MaxAttempts %d is negative", p.MaxAttempts)
	case p.BaseDelay < 0 || p.MaxDelay < 0:
		return fmt.Errorf("retry policy: negative delay")
	case p.MaxDelay > 0 && p.MaxDelay < p.BaseDelay:
		return fmt.Errorf("retry policy: MaxDelay %v below BaseDelay %v", p.MaxDelay, p.BaseDelay)
	case p.Jitter < 0 || p.Jitter > 1:
		return fmt.Errorf("retry policy: Jitter %v outside [0, 1]", p.Jitter)
	}
	return nil
}

// Backoff is the wait after the given failed attempt (1-based), before
// jitter.
func (p RetryPolicy) Backoff(attempt int) time.Duration {
	if p.BaseDelay <= 0 || attempt < 1 {
		return 0
	}
	const maxDuration = time.Duration(1<<63 - 1)
	limit := p.MaxDelay
	if limit <= 0 {
		limit = maxDuration
	}
	d := p.BaseDelay
	for i := 1; i < attempt && d < limit; i++ {
		if d > maxDuration/2 { // doubling would overflow
			return limit
		}
		d *= 2
	}
	return min(d, limit)
}

// exhausted reports whether a task that has been claimed attempts times and
// just failed has used up its tries.
func (p RetryPolicy) exhausted(attempts int) bool {
	return p.MaxAttempts > 0 && attempts >= p.MaxAttempts
}

// FailReason records why a task's last attempt failed.
type FailReason uint8

const (
	// FailNacked means the worker reported failure (Nack).
	FailNacked FailReason = 1
	// FailLeaseExpired means the worker neither acked nor nacked before its
	// lease ran out: it crashed, hung, or lost contact.
	FailLeaseExpired FailReason = 2
)

func (r FailReason) valid() bool { return r == FailNacked || r == FailLeaseExpired }

func (r FailReason) String() string {
	switch r {
	case FailNacked:
		return "nacked"
	case FailLeaseExpired:
		return "lease_expired"
	}
	return fmt.Sprintf("FailReason(%d)", uint8(r))
}

// DeadTask is a task in the dead-letter queue.
type DeadTask struct {
	Task   Task // Attempts is the number of claims it got
	DiedAt time.Time
	Reason FailReason // why its last attempt failed
}
