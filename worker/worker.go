// Package worker runs the claim → handle → ack loop against any queue.Queue,
// renewing each task's lease in the background while its handler runs.
package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"dtq/queue"
)

// ErrLeaseLost is the cause attached to a handler's context when the worker
// loses the task's lease (it expired or was taken over). The handler should
// stop: its result will not be acknowledged.
var ErrLeaseLost = errors.New("worker: lease lost")

// Handler does a task's work. Returning nil acks the task; an error nacks it
// so it is retried. ctx is cancelled, with cause ErrLeaseLost, if the lease
// is lost while the handler runs.
type Handler func(ctx context.Context, t queue.Task) error

// Config configures Run.
type Config struct {
	Queue   queue.Queue
	Handler Handler
	// Concurrency is how many tasks this worker runs at once. Default 1.
	Concurrency int
	// PollInterval is how long to wait after finding the queue empty.
	// Default 100ms.
	PollInterval time.Duration
	// MaxBackoff caps the wait between attempts while the queue is
	// unreachable. Default 5s.
	MaxBackoff time.Duration
	// Log receives operational logs. Default: discard.
	Log *slog.Logger
	// OnResult, if set, is called once per claimed task after the worker
	// decides its outcome. Useful for tests and metrics.
	OnResult func(Result)
}

// Outcome is what the worker did with a claimed task.
type Outcome int

const (
	Acked     Outcome = iota // handler succeeded and the ack was accepted
	Nacked                   // handler failed; task returned for retry
	LeaseLost                // lease was lost; result discarded, someone else will retry
	AckFailed                // handler succeeded but the ack failed for another reason
)

func (o Outcome) String() string {
	return [...]string{"acked", "nacked", "lease_lost", "ack_failed"}[o]
}

// Result describes one claimed task.
type Result struct {
	Task       queue.Task
	Outcome    Outcome
	HandlerErr error // non-nil if the handler failed
	Err        error // non-nil if the queue rejected the ack/nack
}

// Run claims and processes tasks until ctx is cancelled. On cancellation it
// stops claiming, lets in-flight handlers finish and settle, then returns
// nil. It returns an error only for invalid configuration.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Queue == nil || cfg.Handler == nil {
		return errors.New("worker: Queue and Handler are required")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	var wg sync.WaitGroup
	for i := 0; i < cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			loop(ctx, cfg)
		}()
	}
	wg.Wait()
	return nil
}

func loop(ctx context.Context, cfg Config) {
	backoff := cfg.PollInterval
	for ctx.Err() == nil {
		// Taken before the request: the lease cannot have started earlier, so
		// timing it from here can only err on the safe (early) side.
		sent := time.Now()
		c, err := cfg.Queue.Claim()
		switch {
		case err == nil:
			backoff = cfg.PollInterval
			process(cfg, c, sent)
		case errors.Is(err, queue.ErrEmpty):
			sleep(ctx, cfg.PollInterval)
		case errors.Is(err, queue.ErrClosed):
			cfg.Log.Info("queue closed, worker stopping")
			return
		default:
			// Broker unreachable or failing: back off so we don't hammer it.
			cfg.Log.Warn("claim failed, backing off", "err", err, "backoff", backoff)
			sleep(ctx, backoff)
			backoff = min(backoff*2, cfg.MaxBackoff)
		}
	}
}

// process runs one claimed task to its outcome. It deliberately does not use
// the Run context: a shutdown lets the task finish rather than abandoning it
// mid-flight (a SIGKILL abandons it anyway, and the lease covers that case).
func process(cfg Config, c queue.Claimed, sent time.Time) {
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	r := startRenewer(cfg, c.Lease, sent, cancel)

	herr := runHandler(ctx, cfg.Handler, c.Task)
	lease, lost := r.stop()

	res := Result{Task: c.Task, HandlerErr: herr}
	switch {
	case lost:
		res.Outcome = LeaseLost
	case herr == nil:
		res.Err = cfg.Queue.Ack(lease)
		res.Outcome = Acked
		if errors.Is(res.Err, queue.ErrLeaseLost) {
			res.Outcome = LeaseLost
		} else if res.Err != nil {
			res.Outcome = AckFailed
		}
	default:
		res.Err = cfg.Queue.Nack(lease)
		res.Outcome = Nacked
		if errors.Is(res.Err, queue.ErrLeaseLost) {
			res.Outcome = LeaseLost
		}
	}

	log := cfg.Log.With("task", c.Task.ID, "attempt", c.Task.Attempts, "outcome", res.Outcome.String())
	switch res.Outcome {
	case Acked:
		log.Debug("task done")
	case Nacked:
		log.Info("task failed, will retry", "err", herr)
	case LeaseLost:
		// Without idempotency (phase 4) the handler's side effects may now
		// happen twice: whoever claims the task next runs it again.
		log.Warn("lease lost; result discarded", "err", res.Err)
	case AckFailed:
		// The ack may or may not have reached the broker. If it did not, the
		// lease expires and the task is redelivered.
		log.Warn("ack failed; task may be redelivered", "err", res.Err)
	}
	if cfg.OnResult != nil {
		cfg.OnResult(res)
	}
}

// runHandler converts a handler panic into an error so one bad task cannot
// take down the worker (it will be nacked and retried).
func runHandler(ctx context.Context, h Handler, t queue.Task) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("handler panicked: %v", p)
		}
	}()
	return h(ctx, t)
}

// renewer extends a lease in the background until stopped.
//
// All its timing uses this machine's clock: expiresAt is when the lease ends
// by our reckoning (request send time + TTL), which is never later than the
// broker's view. The broker's Deadline is never compared with time.Now().
type renewer struct {
	mu        sync.Mutex
	lease     queue.Lease
	expiresAt time.Time
	lost      bool
	done      chan struct{}
	exit      chan struct{}
}

func startRenewer(cfg Config, l queue.Lease, sent time.Time, cancel context.CancelCauseFunc) *renewer {
	r := &renewer{lease: l, expiresAt: sent.Add(l.TTL), done: make(chan struct{}), exit: make(chan struct{})}
	length := l.TTL
	go func() {
		defer close(r.exit)
		if length <= 0 {
			r.markLost(cancel)
			return
		}
		// Renew at a third of the lease, so a renewal can fail twice and the
		// lease still has not run out.
		tick := time.NewTicker(length / 3)
		defer tick.Stop()
		for {
			select {
			case <-r.done:
				return
			case <-tick.C:
			}
			r.mu.Lock()
			cur, expiresAt := r.lease, r.expiresAt
			r.mu.Unlock()
			sent := time.Now()
			next, err := cfg.Queue.Extend(cur, length)
			switch {
			case err == nil:
				r.mu.Lock()
				r.lease, r.expiresAt = next, sent.Add(next.TTL)
				r.mu.Unlock()
			case errors.Is(err, queue.ErrLeaseLost):
				r.markLost(cancel)
				return
			case !time.Now().Before(expiresAt):
				// Couldn't renew in time; by the broker's clock it is gone.
				r.markLost(cancel)
				return
			default:
				cfg.Log.Warn("lease renewal failed, will retry", "task", cur.TaskID, "err", err)
			}
		}
	}()
	return r
}

func (r *renewer) markLost(cancel context.CancelCauseFunc) {
	r.mu.Lock()
	r.lost = true
	r.mu.Unlock()
	cancel(ErrLeaseLost)
}

// stop ends renewal and returns the latest lease and whether it was lost.
func (r *renewer) stop() (queue.Lease, bool) {
	close(r.done)
	<-r.exit
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lease, r.lost
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
