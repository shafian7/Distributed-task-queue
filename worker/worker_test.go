package worker

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dtq/broker"
	"dtq/queue"
)

// harness runs a worker in the background and records every Result.
type harness struct {
	mu       sync.Mutex
	results  []Result
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
	stopped  bool
}

func start(t *testing.T, cfg Config) *harness {
	t.Helper()
	h := &harness{done: make(chan error, 1)}
	cfg.OnResult = func(r Result) {
		h.mu.Lock()
		h.results = append(h.results, r)
		h.mu.Unlock()
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 5 * time.Millisecond
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	go func() { h.done <- Run(ctx, cfg) }()
	t.Cleanup(func() { h.stop(t) })
	return h
}

// stop cancels the worker and waits for Run to return. Safe to call twice
// (tests call it explicitly, and cleanup calls it again).
func (h *harness) stop(t *testing.T) {
	h.stopOnce.Do(func() {
		h.cancel()
		select {
		case <-h.done:
			h.stopped = true
		case <-time.After(10 * time.Second):
		}
	})
	if !h.stopped {
		t.Fatal("worker did not stop")
	}
}

func (h *harness) outcomes() map[Outcome]int {
	h.mu.Lock()
	defer h.mu.Unlock()
	m := map[Outcome]int{}
	for _, r := range h.results {
		m[r.Outcome]++
	}
	return m
}

// waitDone polls until the queue reports n tasks done.
func waitDone(t *testing.T, q queue.Queue, n int) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		st, err := q.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if st.Done >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	st, _ := q.Stats()
	t.Fatalf("timed out waiting for %d done; stats %+v", n, st)
}

func enqueueN(t *testing.T, q queue.Queue, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if _, err := q.Enqueue([]byte(fmt.Sprint(i))); err != nil {
			t.Fatal(err)
		}
	}
}

// counter counts handler executions per task.
type counter struct {
	mu sync.Mutex
	n  map[queue.TaskID]int
}

func (c *counter) inc(id queue.TaskID) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[queue.TaskID]int{}
	}
	c.n[id]++
	return c.n[id]
}

func TestProcessesEveryTaskOnce(t *testing.T) {
	q := queue.NewMemory()
	enqueueN(t, q, 200)
	var runs counter
	h := start(t, Config{Queue: q, Concurrency: 8, Handler: func(_ context.Context, tk queue.Task) error {
		runs.inc(tk.ID)
		return nil
	}})
	waitDone(t, q, 200)
	h.stop(t)
	if len(runs.n) != 200 {
		t.Fatalf("%d distinct tasks ran, want 200", len(runs.n))
	}
	for id, n := range runs.n {
		if n != 1 {
			t.Fatalf("%s ran %d times", id, n)
		}
	}
	if got := h.outcomes(); got[Acked] != 200 || len(got) != 1 {
		t.Fatalf("outcomes = %v", got)
	}
}

func TestFailedTaskIsRetried(t *testing.T) {
	q := queue.NewMemory()
	enqueueN(t, q, 1)
	h := start(t, Config{Queue: q, Handler: func(_ context.Context, tk queue.Task) error {
		if tk.Attempts < 3 {
			return fmt.Errorf("transient failure on attempt %d", tk.Attempts)
		}
		return nil
	}})
	waitDone(t, q, 1)
	h.stop(t)
	if got := h.outcomes(); got[Nacked] != 2 || got[Acked] != 1 {
		t.Fatalf("outcomes = %v, want 2 nacked then 1 acked", got)
	}
}

func TestHandlerPanicIsNacked(t *testing.T) {
	q := queue.NewMemory()
	enqueueN(t, q, 1)
	h := start(t, Config{Queue: q, Handler: func(_ context.Context, tk queue.Task) error {
		if tk.Attempts == 1 {
			panic("boom")
		}
		return nil
	}})
	waitDone(t, q, 1)
	h.stop(t)
	if got := h.outcomes(); got[Nacked] != 1 || got[Acked] != 1 {
		t.Fatalf("outcomes = %v", got)
	}
}

// A task four times longer than its lease keeps the lease and runs once.
func testLongTaskKeepsLease(t *testing.T, q queue.Queue) {
	enqueueN(t, q, 1)
	var runs counter
	h := start(t, Config{Queue: q, Concurrency: 2, Handler: func(ctx context.Context, tk queue.Task) error {
		runs.inc(tk.ID)
		select {
		case <-time.After(600 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}})
	waitDone(t, q, 1)
	h.stop(t)
	if n := runs.n["t-00000001"]; n != 1 {
		t.Fatalf("task ran %d times; renewal failed to keep the lease", n)
	}
	if got := h.outcomes(); got[Acked] != 1 || len(got) != 1 {
		t.Fatalf("outcomes = %v", got)
	}
}

func TestLongTaskKeepsLease(t *testing.T) {
	testLongTaskKeepsLease(t, queue.NewMemory(queue.WithVisibilityTimeout(150*time.Millisecond)))
}

// Same over HTTP: the lease's TTL must survive the wire for renewal to work.
func TestLongTaskKeepsLeaseOverHTTP(t *testing.T) {
	q := queue.NewMemory(queue.WithVisibilityTimeout(150 * time.Millisecond))
	srv := httptest.NewServer(broker.NewServer(q, nil))
	defer srv.Close()
	c := broker.NewClient(srv.URL, nil)
	defer c.Close()
	testLongTaskKeepsLease(t, c)
}

// skewedQueue reports deadlines from a broker whose clock is off by skew.
type skewedQueue struct {
	queue.Queue
	skew time.Duration
}

func (s skewedQueue) Claim() (queue.Claimed, error) {
	c, err := s.Queue.Claim()
	c.Lease.Deadline = c.Lease.Deadline.Add(s.skew)
	return c, err
}

func (s skewedQueue) Extend(l queue.Lease, d time.Duration) (queue.Lease, error) {
	n, err := s.Queue.Extend(l, d)
	n.Deadline = n.Deadline.Add(s.skew)
	return n, err
}

// The worker must never compare its clock with the broker's deadlines.
func TestBrokerClockSkewDoesNotMatter(t *testing.T) {
	for _, skew := range []time.Duration{-time.Hour, time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			q := queue.NewMemory(queue.WithVisibilityTimeout(150 * time.Millisecond))
			testLongTaskKeepsLease(t, skewedQueue{q, skew})
		})
	}
}

// stolenQueue loses every lease at the first renewal, as if the worker had
// stalled past its deadline and another worker took the task.
type stolenQueue struct {
	queue.Queue
	acks atomic.Int64
}

func (s *stolenQueue) Extend(queue.Lease, time.Duration) (queue.Lease, error) {
	return queue.Lease{}, queue.ErrLeaseLost
}

func (s *stolenQueue) Ack(l queue.Lease) error {
	s.acks.Add(1)
	return s.Queue.Ack(l)
}

func TestLeaseLossCancelsHandlerAndSkipsAck(t *testing.T) {
	q := &stolenQueue{Queue: queue.NewMemory(queue.WithVisibilityTimeout(150 * time.Millisecond))}
	enqueueN(t, q, 1)
	cause := make(chan error, 1)
	h := start(t, Config{Queue: q, Handler: func(ctx context.Context, tk queue.Task) error {
		if tk.Attempts > 1 {
			return nil // a later attempt may succeed; we only inspect the first
		}
		select {
		case <-ctx.Done():
			cause <- context.Cause(ctx)
			return ctx.Err()
		case <-time.After(5 * time.Second):
			cause <- nil
			return nil
		}
	}})
	select {
	case err := <-cause:
		if !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("handler context cause = %v, want ErrLeaseLost", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("handler was never cancelled")
	}
	h.stop(t)
	h.mu.Lock()
	first := h.results[0]
	h.mu.Unlock()
	if first.Outcome != LeaseLost {
		t.Fatalf("first outcome = %v, want lease_lost", first.Outcome)
	}
	// The worker must not try to ack a task it no longer owns; only the
	// (successful) later attempt may have acked.
	if n := q.acks.Load(); n > int64(h.outcomes()[Acked]) {
		t.Fatalf("%d acks sent for %d acked outcomes", n, h.outcomes()[Acked])
	}
}

// flakyQueue fails the first n claims as if the broker were down.
type flakyQueue struct {
	queue.Queue
	failures atomic.Int64
}

func (f *flakyQueue) Claim() (queue.Claimed, error) {
	if f.failures.Add(-1) >= 0 {
		return queue.Claimed{}, broker.ErrUnavailable
	}
	return f.Queue.Claim()
}

func TestBacksOffWhileBrokerUnavailable(t *testing.T) {
	q := &flakyQueue{Queue: queue.NewMemory()}
	q.failures.Store(4)
	enqueueN(t, q, 3)
	start(t, Config{Queue: q, PollInterval: time.Millisecond, MaxBackoff: 20 * time.Millisecond,
		Handler: func(context.Context, queue.Task) error { return nil }})
	waitDone(t, q, 3)
}

// SIGTERM-style shutdown: stop claiming, but finish and ack the task in hand.
func TestShutdownFinishesInFlightTask(t *testing.T) {
	q := queue.NewMemory()
	enqueueN(t, q, 2)
	started := make(chan struct{})
	release := make(chan struct{})
	h := start(t, Config{Queue: q, Handler: func(context.Context, queue.Task) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil
	}})
	<-started
	h.cancel() // shutdown requested while the handler is running
	time.Sleep(20 * time.Millisecond)
	close(release)
	h.stop(t)
	st, _ := q.Stats()
	if st.Done != 1 || st.Pending != 1 {
		t.Fatalf("Stats = %+v, want the in-flight task acked and the other left pending", st)
	}
}
