// Package queuetest provides the contract suite every queue.Queue
// implementation must pass, so in-process, on-disk and remote backends are
// held to exactly the same behavior.
package queuetest

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dtq/queue"
)

// Factory returns a fresh, empty queue built with opts. It should register
// its own cleanup with t.
type Factory func(t *testing.T, opts ...queue.Option) queue.Queue

// Run exercises behavior every queue.Queue implementation must have. Each
// subtest calls newQ for a fresh, empty queue built with the given options.
func Run(t *testing.T, newQ Factory) {
	t.Run("EmptyClaim", func(t *testing.T) {
		q := newQ(t)
		if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) {
			t.Fatalf("Claim on empty = %v, want ErrEmpty", err)
		}
	})

	t.Run("FIFO", func(t *testing.T) {
		q := newQ(t)
		var ids []queue.TaskID
		for i := 0; i < 5; i++ {
			ids = append(ids, mustEnqueue(t, q, fmt.Sprint(i)))
		}
		for i, want := range ids {
			c := mustClaim(t, q)
			if c.Task.ID != want || string(c.Task.Payload) != fmt.Sprint(i) {
				t.Fatalf("claim %d = %s/%q, want %s/%q", i, c.Task.ID, c.Task.Payload, want, fmt.Sprint(i))
			}
		}
	})

	t.Run("AckRemovesPermanently", func(t *testing.T) {
		q := newQ(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		if c.Task.Attempts != 1 {
			t.Fatalf("Attempts = %d, want 1", c.Task.Attempts)
		}
		if err := q.Ack(c.Lease); err != nil {
			t.Fatalf("Ack: %v", err)
		}
		if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) {
			t.Fatalf("Claim after ack = %v, want ErrEmpty", err)
		}
		if s := mustStats(t, q); s != (queue.Stats{Done: 1}) {
			t.Fatalf("queue.Stats = %+v", s)
		}
	})

	t.Run("InFlightNotReclaimable", func(t *testing.T) {
		q := newQ(t)
		mustEnqueue(t, q, "x")
		mustClaim(t, q)
		if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) {
			t.Fatalf("second Claim = %v, want queue.ErrEmpty (task is leased)", err)
		}
		if s := mustStats(t, q); s != (queue.Stats{InFlight: 1}) {
			t.Fatalf("queue.Stats = %+v", s)
		}
	})

	t.Run("DoubleAckRejected", func(t *testing.T) {
		q := newQ(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		if err := q.Ack(c.Lease); err != nil {
			t.Fatal(err)
		}
		if err := q.Ack(c.Lease); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("second Ack = %v, want ErrLeaseLost", err)
		}
		if err := q.Nack(c.Lease); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("Nack after Ack = %v, want ErrLeaseLost", err)
		}
		if got := mustStats(t, q).Done; got != 1 {
			t.Fatalf("Done = %d, want 1", got)
		}
	})

	t.Run("UnknownLeaseRejected", func(t *testing.T) {
		q := newQ(t)
		if err := q.Ack(queue.Lease{TaskID: "nope", Token: 1}); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("Ack unknown = %v, want ErrLeaseLost", err)
		}
	})

	t.Run("NackRequeuesAndCountsAttempts", func(t *testing.T) {
		q := newQ(t)
		mustEnqueue(t, q, "x")
		c1 := mustClaim(t, q)
		if err := q.Nack(c1.Lease); err != nil {
			t.Fatal(err)
		}
		c2 := mustClaim(t, q)
		if c2.Task.ID != c1.Task.ID || c2.Task.Attempts != 2 {
			t.Fatalf("reclaim = %s attempts=%d, want %s attempts=2", c2.Task.ID, c2.Task.Attempts, c1.Task.ID)
		}
		if c2.Lease.Token <= c1.Lease.Token {
			t.Fatalf("token did not increase: %d -> %d", c1.Lease.Token, c2.Lease.Token)
		}
	})

	// The fencing property: once a task is re-claimed, the previous holder's
	// lease must be dead, even though it names the same task.
	t.Run("StaleTokenFenced", func(t *testing.T) {
		q := newQ(t)
		mustEnqueue(t, q, "x")
		old := mustClaim(t, q)
		if err := q.Nack(old.Lease); err != nil {
			t.Fatal(err)
		}
		cur := mustClaim(t, q)
		if err := q.Ack(old.Lease); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("Ack with stale token = %v, want ErrLeaseLost", err)
		}
		if err := q.Ack(cur.Lease); err != nil {
			t.Fatalf("Ack with current token: %v", err)
		}
	})

	t.Run("NackGoesToTail", func(t *testing.T) {
		q := newQ(t)
		a := mustEnqueue(t, q, "a")
		b := mustEnqueue(t, q, "b")
		ca := mustClaim(t, q)
		if err := q.Nack(ca.Lease); err != nil {
			t.Fatal(err)
		}
		if got := mustClaim(t, q).Task.ID; got != b {
			t.Fatalf("after nack got %s, want %s (a failing task must not block others)", got, b)
		}
		if got := mustClaim(t, q).Task.ID; got != a {
			t.Fatalf("then got %s, want %s", got, a)
		}
	})

	t.Run("PayloadIsCopied", func(t *testing.T) {
		q := newQ(t)
		in := []byte("hello")
		mustEnqueueBytes(t, q, in)
		in[0] = 'X' // caller mutates its slice after enqueue
		c1 := mustClaim(t, q)
		if string(c1.Task.Payload) != "hello" {
			t.Fatalf("enqueue aliased caller slice: %q", c1.Task.Payload)
		}
		c1.Task.Payload[0] = 'Y' // worker mutates the returned slice
		if err := q.Nack(c1.Lease); err != nil {
			t.Fatal(err)
		}
		if c2 := mustClaim(t, q); string(c2.Task.Payload) != "hello" {
			t.Fatalf("claim aliased stored payload: %q", c2.Task.Payload)
		}
	})

	t.Run("PayloadLimit", func(t *testing.T) {
		q := newQ(t)
		if _, err := q.Enqueue(make([]byte, queue.MaxPayload+1)); !errors.Is(err, queue.ErrPayloadTooLarge) {
			t.Fatalf("Enqueue oversized = %v, want ErrPayloadTooLarge", err)
		}
		if s := mustStats(t, q); s != (queue.Stats{}) {
			t.Fatalf("queue.Stats = %+v, want empty", s)
		}
	})

	t.Run("ClosedRejectsOps", func(t *testing.T) {
		q := newQ(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		if err := q.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := q.Enqueue(nil); !errors.Is(err, queue.ErrClosed) {
			t.Fatalf("Enqueue after close = %v", err)
		}
		if _, err := q.Claim(); !errors.Is(err, queue.ErrClosed) {
			t.Fatalf("Claim after close = %v", err)
		}
		if err := q.Ack(c.Lease); !errors.Is(err, queue.ErrClosed) {
			t.Fatalf("Ack after close = %v", err)
		}
	})

	// Many goroutines race to claim; each task must be handed to exactly one
	// claimer and acked exactly once. Run with -race.
	t.Run("ConcurrentClaimsAreExclusive", func(t *testing.T) {
		q := newQ(t)
		const n, workers = 2000, 16
		for i := 0; i < n; i++ {
			mustEnqueue(t, q, fmt.Sprint(i))
		}
		var (
			seen  sync.Map
			dupes atomic.Int64
			acked atomic.Int64
			wg    sync.WaitGroup
		)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					c, err := q.Claim()
					if errors.Is(err, queue.ErrEmpty) {
						return
					}
					if err != nil {
						t.Error(err)
						return
					}
					if _, loaded := seen.LoadOrStore(c.Task.ID, true); loaded {
						dupes.Add(1)
					}
					if err := q.Ack(c.Lease); err != nil {
						t.Error(err)
						return
					}
					acked.Add(1)
				}
			}()
		}
		wg.Wait()
		if dupes.Load() != 0 || acked.Load() != n {
			t.Fatalf("dupes=%d acked=%d, want 0/%d", dupes.Load(), acked.Load(), n)
		}
		if s := mustStats(t, q); s != (queue.Stats{Done: n}) {
			t.Fatalf("queue.Stats = %+v", s)
		}
	})

	// --- Leases and visibility timeout, all on a hand-moved clock. ---

	const vis = 10 * time.Second
	leased := func(t *testing.T) (queue.Queue, *Clock) {
		clk := NewClock()
		return newQ(t, queue.WithClock(clk.Now), queue.WithVisibilityTimeout(vis)), clk
	}

	t.Run("ClaimSetsDeadline", func(t *testing.T) {
		q, clk := leased(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		if want := clk.Now().Add(vis); !c.Lease.Deadline.Equal(want) {
			t.Fatalf("Deadline = %v, want %v", c.Lease.Deadline, want)
		}
		if c.Lease.TTL != vis {
			t.Fatalf("TTL = %v, want %v", c.Lease.TTL, vis)
		}
	})

	t.Run("AckJustBeforeDeadline", func(t *testing.T) {
		q, clk := leased(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		clk.Advance(vis - time.Nanosecond)
		if err := q.Ack(c.Lease); err != nil {
			t.Fatalf("Ack 1ns before deadline: %v", err)
		}
	})

	// The deadline is exclusive and authoritative: at that instant the lease is
	// dead, even though nobody else has claimed the task yet.
	t.Run("AckAtDeadlineFails", func(t *testing.T) {
		q, clk := leased(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		clk.Advance(vis)
		if err := q.Ack(c.Lease); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("Ack at deadline = %v, want ErrLeaseLost", err)
		}
		if s := mustStats(t, q); s != (queue.Stats{Pending: 1}) {
			t.Fatalf("queue.Stats = %+v, want the task back in pending", s)
		}
	})

	// The core redelivery path: a worker vanishes, its lease expires, someone
	// else gets the task, and the vanished worker is fenced out if it returns.
	t.Run("ExpiredLeaseIsRedelivered", func(t *testing.T) {
		q, clk := leased(t)
		mustEnqueue(t, q, "x")
		zombie := mustClaim(t, q)
		if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) {
			t.Fatalf("Claim while leased = %v, want ErrEmpty", err)
		}
		clk.Advance(vis)
		fresh := mustClaim(t, q)
		if fresh.Task.ID != zombie.Task.ID || fresh.Task.Attempts != 2 || fresh.Lease.Token <= zombie.Lease.Token {
			t.Fatalf("redelivered %+v / %+v after %+v", fresh.Task, fresh.Lease, zombie.Lease)
		}
		if err := q.Ack(zombie.Lease); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("zombie Ack = %v, want ErrLeaseLost", err)
		}
		if err := q.Ack(fresh.Lease); err != nil {
			t.Fatalf("Ack by current holder: %v", err)
		}
	})

	t.Run("ExtendKeepsLeaseAlive", func(t *testing.T) {
		q, clk := leased(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		clk.Advance(8 * time.Second)
		renewed, err := q.Extend(c.Lease, vis)
		if err != nil {
			t.Fatal(err)
		}
		if renewed.Token != c.Lease.Token || !renewed.Deadline.Equal(clk.Now().Add(vis)) || renewed.TTL != vis {
			t.Fatalf("renewed = %+v", renewed)
		}
		clk.Advance(8 * time.Second) // past the original deadline
		if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) {
			t.Fatalf("Claim of extended task = %v, want ErrEmpty", err)
		}
		if err := q.Ack(renewed); err != nil {
			t.Fatalf("Ack after extend: %v", err)
		}
	})

	t.Run("ExtendRules", func(t *testing.T) {
		q, clk := leased(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		if _, err := q.Extend(c.Lease, 0); !errors.Is(err, queue.ErrInvalidDuration) {
			t.Fatalf("Extend(0) = %v, want ErrInvalidDuration", err)
		}
		clk.Advance(vis)
		if _, err := q.Extend(c.Lease, vis); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("Extend expired = %v, want ErrLeaseLost", err)
		}
	})

	t.Run("NackAfterDeadlineFails", func(t *testing.T) {
		q, clk := leased(t)
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		clk.Advance(vis + time.Second)
		if err := q.Nack(c.Lease); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("Nack expired = %v, want ErrLeaseLost", err)
		}
		if c2 := mustClaim(t, q); c2.Task.Attempts != 2 {
			t.Fatalf("Attempts = %d, want 2", c2.Task.Attempts)
		}
	})

	t.Run("ReapReturnsExpiredInClaimOrder", func(t *testing.T) {
		q, clk := leased(t)
		for i := 0; i < 4; i++ {
			mustEnqueue(t, q, fmt.Sprint(i))
		}
		var held []queue.Claimed
		for i := 0; i < 3; i++ {
			held = append(held, mustClaim(t, q))
		}
		clk.Advance(vis / 2)
		if _, err := q.Extend(held[1].Lease, vis); err != nil { // keep the middle one
			t.Fatal(err)
		}
		clk.Advance(vis / 2)
		n, err := q.Reap()
		if err != nil || n != 2 {
			t.Fatalf("Reap = %d, %v; want 2", n, err)
		}
		if s := mustStats(t, q); s != (queue.Stats{Pending: 3, InFlight: 1}) {
			t.Fatalf("queue.Stats = %+v", s)
		}
		order := []queue.TaskID{mustClaim(t, q).Task.ID, mustClaim(t, q).Task.ID, mustClaim(t, q).Task.ID}
		want := []queue.TaskID{"t-00000004", held[0].Task.ID, held[2].Task.ID}
		if fmt.Sprint(order) != fmt.Sprint(want) {
			t.Fatalf("claim order after reap = %v, want %v", order, want)
		}
	})

	t.Run("ProcessOne", func(t *testing.T) {
		q := newQ(t)
		mustEnqueue(t, q, "ok")
		mustEnqueue(t, q, "fail")
		h := func(tk queue.Task) error {
			if string(tk.Payload) == "fail" {
				return errors.New("boom")
			}
			return nil
		}
		if err := queue.ProcessOne(q, h); err != nil {
			t.Fatalf("ok task: %v", err)
		}
		if err := queue.ProcessOne(q, h); err == nil {
			t.Fatal("fail task: want error")
		}
		if s := mustStats(t, q); s != (queue.Stats{Pending: 1, Done: 1}) {
			t.Fatalf("queue.Stats = %+v, want failed task requeued", s)
		}
		if err := queue.ProcessOne(newQ(t), h); !errors.Is(err, queue.ErrEmpty) {
			t.Fatalf("empty = %v", err)
		}
	})
}

func mustEnqueue(t *testing.T, q queue.Queue, payload string) queue.TaskID {
	t.Helper()
	return mustEnqueueBytes(t, q, []byte(payload))
}

func mustEnqueueBytes(t *testing.T, q queue.Queue, payload []byte) queue.TaskID {
	t.Helper()
	id, err := q.Enqueue(payload)
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	return id
}

func mustClaim(t *testing.T, q queue.Queue) queue.Claimed {
	t.Helper()
	c, err := q.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return c
}

func mustStats(t testing.TB, q queue.Queue) queue.Stats {
	t.Helper()
	s, err := q.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	return s
}

// Clock is a hand-driven clock for lease tests: pass Now to queue.WithClock.
type Clock struct {
	mu  sync.Mutex
	now time.Time
}

// NewClock returns a Clock set to a fixed instant.
func NewClock() *Clock {
	return &Clock{now: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}
}

// Now returns the clock's current time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Advance moves the clock forward by d.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}
