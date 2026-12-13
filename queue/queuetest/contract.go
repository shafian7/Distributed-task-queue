// Package queuetest provides the contract suite every queue.Queue
// implementation must pass, so in-process, on-disk and remote backends are
// held to exactly the same behavior.
package queuetest

import (
	"errors"
	"fmt"
	"strings"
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

	t.Run("IdempotentEnqueueDedupes", func(t *testing.T) {
		q := newQ(t)
		id, created, err := q.EnqueueIdempotent("order-42", []byte("a"))
		if err != nil || !created {
			t.Fatalf("first = %s, %v, %v", id, created, err)
		}
		// A retry, even with another payload, returns the same task.
		id2, created2, err := q.EnqueueIdempotent("order-42", []byte("b"))
		if err != nil || created2 || id2 != id {
			t.Fatalf("retry = %s, %v, %v; want %s, false", id2, created2, err, id)
		}
		other, created3, err := q.EnqueueIdempotent("order-43", []byte("c"))
		if err != nil || !created3 || other == id {
			t.Fatalf("other key = %s, %v, %v", other, created3, err)
		}
		plain := mustEnqueue(t, q, "plain") // keyless enqueues are unaffected
		if s := mustStats(t, q); s.Pending != 3 {
			t.Fatalf("Stats = %+v, want 3 pending", s)
		}
		c := mustClaim(t, q)
		if c.Task.ID != id || string(c.Task.Payload) != "a" {
			t.Fatalf("claimed %s %q, want %s with the first payload", c.Task.ID, c.Task.Payload, id)
		}
		_ = plain
	})

	// The key outlives the task: a retry after the task is done must not
	// bring it back.
	t.Run("IdempotentKeyOutlivesTask", func(t *testing.T) {
		q := newQ(t)
		id, _, err := q.EnqueueIdempotent("k", []byte("x"))
		if err != nil {
			t.Fatal(err)
		}
		c := mustClaim(t, q)
		if got, created, _ := q.EnqueueIdempotent("k", nil); got != id || created {
			t.Fatalf("retry while in flight = %s, %v", got, created)
		}
		if err := q.Ack(c.Lease); err != nil {
			t.Fatal(err)
		}
		if got, created, _ := q.EnqueueIdempotent("k", nil); got != id || created {
			t.Fatalf("retry after ack = %s, %v", got, created)
		}
		if s := mustStats(t, q); s != (queue.Stats{Done: 1}) {
			t.Fatalf("Stats = %+v, want only the one done task", s)
		}
	})

	t.Run("IdempotentKeyExpires", func(t *testing.T) {
		clk := NewClock()
		q := newQ(t, queue.WithClock(clk.Now), queue.WithDedupWindow(time.Minute))
		id, _, _ := q.EnqueueIdempotent("k", nil)
		clk.Advance(time.Minute - time.Nanosecond)
		if got, created, _ := q.EnqueueIdempotent("k", nil); got != id || created {
			t.Fatalf("just inside window = %s, %v", got, created)
		}
		clk.Advance(time.Nanosecond) // the window ends: the key is forgotten
		id2, created, err := q.EnqueueIdempotent("k", nil)
		if err != nil || !created || id2 == id {
			t.Fatalf("after window = %s, %v, %v; want a new task", id2, created, err)
		}
		// The new task's window starts from its own enqueue.
		clk.Advance(30 * time.Second)
		if got, created, _ := q.EnqueueIdempotent("k", nil); got != id2 || created {
			t.Fatalf("retry of new task = %s, %v", got, created)
		}
	})

	t.Run("IdempotentKeyValidation", func(t *testing.T) {
		q := newQ(t)
		for _, k := range []string{"", strings.Repeat("k", queue.MaxKeyLen+1)} {
			if _, _, err := q.EnqueueIdempotent(k, nil); !errors.Is(err, queue.ErrInvalidKey) {
				t.Fatalf("key of %d bytes: %v", len(k), err)
			}
		}
		if _, _, err := q.EnqueueIdempotent("k", make([]byte, queue.MaxPayload+1)); !errors.Is(err, queue.ErrPayloadTooLarge) {
			t.Fatalf("oversized: %v", err)
		}
		// A failed enqueue must not reserve the key.
		if _, created, err := q.EnqueueIdempotent("k", nil); err != nil || !created {
			t.Fatalf("after rejected payload = %v, %v", created, err)
		}
		if _, created, err := q.EnqueueIdempotent(strings.Repeat("k", queue.MaxKeyLen), nil); err != nil || !created {
			t.Fatalf("max-length key = %v, %v", created, err)
		}
		q.Close()
		if _, _, err := q.EnqueueIdempotent("z", nil); !errors.Is(err, queue.ErrClosed) {
			t.Fatalf("after close: %v", err)
		}
	})

	t.Run("ConcurrentIdempotentEnqueue", func(t *testing.T) {
		q := newQ(t)
		const n = 16
		var wg sync.WaitGroup
		var createdCount atomic.Int32
		ids := make([]queue.TaskID, n)
		start := make(chan struct{})
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				id, created, err := q.EnqueueIdempotent("same", []byte(fmt.Sprint(i)))
				if err != nil {
					t.Error(err)
				}
				if created {
					createdCount.Add(1)
				}
				ids[i] = id
			}(i)
		}
		close(start)
		wg.Wait()
		if createdCount.Load() != 1 {
			t.Fatalf("%d callers created a task, want 1", createdCount.Load())
		}
		for _, id := range ids {
			if id != ids[0] {
				t.Fatalf("callers got different IDs: %v", ids)
			}
		}
		if s := mustStats(t, q); s.Pending != 1 {
			t.Fatalf("Stats = %+v", s)
		}
	})

	// --- Retry policy: backoff and dead-letter queue ---

	t.Run("NackBacksOffExponentially", func(t *testing.T) {
		clk := NewClock()
		q := newQ(t, queue.WithClock(clk.Now), queue.WithRetryPolicy(queue.RetryPolicy{
			BaseDelay: time.Second, MaxDelay: 4 * time.Second,
		}))
		mustEnqueue(t, q, "x")
		// Waits after attempts 1..5: 1s, 2s, 4s, then capped at 4s.
		for attempt, wait := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 4 * time.Second, 4 * time.Second} {
			c := mustClaim(t, q)
			if c.Task.Attempts != attempt+1 {
				t.Fatalf("attempt %d: Attempts = %d", attempt+1, c.Task.Attempts)
			}
			if err := q.Nack(c.Lease); err != nil {
				t.Fatal(err)
			}
			if s := mustStats(t, q); s != (queue.Stats{Delayed: 1}) {
				t.Fatalf("after nack %d: Stats = %+v", attempt+1, s)
			}
			clk.Advance(wait - time.Nanosecond)
			if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) {
				t.Fatalf("attempt %d: claimable before its %v backoff: %v", attempt+1, wait, err)
			}
			clk.Advance(time.Nanosecond) // the wait is over at exactly readyAt
			if s := mustStats(t, q); s != (queue.Stats{Pending: 1}) {
				t.Fatalf("after wait %d: Stats = %+v", attempt+1, s)
			}
		}
	})

	// A crashed worker's task (expired lease) backs off like a nack.
	t.Run("ExpiryBacksOff", func(t *testing.T) {
		clk := NewClock()
		q := newQ(t, queue.WithClock(clk.Now), queue.WithVisibilityTimeout(10*time.Second),
			queue.WithRetryPolicy(queue.RetryPolicy{BaseDelay: 3 * time.Second}))
		mustEnqueue(t, q, "x")
		mustClaim(t, q)
		clk.Advance(10 * time.Second) // lease dies
		if n, err := q.Reap(); err != nil || n != 1 {
			t.Fatalf("Reap = %d, %v", n, err)
		}
		clk.Advance(3*time.Second - time.Nanosecond)
		if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) {
			t.Fatalf("claimable during backoff: %v", err)
		}
		clk.Advance(time.Nanosecond)
		if c := mustClaim(t, q); c.Task.Attempts != 2 {
			t.Fatalf("Attempts = %d", c.Task.Attempts)
		}
	})

	// A delayed task that becomes ready joins the tail behind tasks already
	// waiting, and backoff never blocks other tasks.
	t.Run("DelayedTaskDoesNotBlockOthers", func(t *testing.T) {
		clk := NewClock()
		q := newQ(t, queue.WithClock(clk.Now), queue.WithRetryPolicy(queue.RetryPolicy{BaseDelay: time.Minute}))
		a := mustEnqueue(t, q, "a")
		b := mustEnqueue(t, q, "b")
		if err := q.Nack(mustClaim(t, q).Lease); err != nil { // a backs off
			t.Fatal(err)
		}
		if c := mustClaim(t, q); c.Task.ID != b {
			t.Fatalf("claimed %s, want %s while %s backs off", c.Task.ID, b, a)
		}
		cc := mustEnqueue(t, q, "c")
		clk.Advance(time.Minute)
		if c := mustClaim(t, q); c.Task.ID != cc {
			t.Fatalf("claimed %s, want %s (it was waiting first)", c.Task.ID, cc)
		}
		if c := mustClaim(t, q); c.Task.ID != a {
			t.Fatalf("claimed %s, want retried %s", c.Task.ID, a)
		}
	})

	t.Run("JitterStaysInRange", func(t *testing.T) {
		clk := NewClock()
		q := newQ(t, queue.WithClock(clk.Now), queue.WithRetryPolicy(queue.RetryPolicy{
			BaseDelay: time.Second, Jitter: 0.5,
		}))
		for i := 0; i < 20; i++ {
			mustEnqueue(t, q, "x")
		}
		for i := 0; i < 20; i++ {
			if err := q.Nack(mustClaim(t, q).Lease); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(500*time.Millisecond - time.Nanosecond)
		if s := mustStats(t, q); s.Delayed != 20 {
			t.Fatalf("before the minimum wait: %+v", s)
		}
		clk.Advance(500 * time.Millisecond)
		if s := mustStats(t, q); s.Pending != 20 {
			t.Fatalf("after the maximum wait: %+v", s)
		}
	})

	t.Run("ExhaustedTaskIsDeadLettered", func(t *testing.T) {
		clk := NewClock()
		q := newQ(t, queue.WithClock(clk.Now), queue.WithRetryPolicy(queue.RetryPolicy{MaxAttempts: 3}))
		id := mustEnqueue(t, q, "poison")
		for i := 1; i <= 3; i++ {
			c := mustClaim(t, q)
			clk.Advance(time.Second)
			if err := q.Nack(c.Lease); err != nil {
				t.Fatal(err)
			}
		}
		if s := mustStats(t, q); s != (queue.Stats{Dead: 1}) {
			t.Fatalf("Stats = %+v, want one dead task", s)
		}
		if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) {
			t.Fatalf("dead task still claimable: %v", err)
		}
		dead, err := q.Dead()
		if err != nil || len(dead) != 1 {
			t.Fatalf("Dead = %+v, %v", dead, err)
		}
		d := dead[0]
		if d.Task.ID != id || string(d.Task.Payload) != "poison" || d.Task.Attempts != 3 ||
			d.Reason != queue.FailNacked || !d.DiedAt.Equal(clk.Now()) {
			t.Fatalf("dead task = %+v", d)
		}
	})

	// A task that crashes its worker every time is dead-lettered too:
	// attempts are counted at claim, not on failure.
	t.Run("CrashingTaskIsDeadLettered", func(t *testing.T) {
		clk := NewClock()
		q := newQ(t, queue.WithClock(clk.Now), queue.WithVisibilityTimeout(time.Second),
			queue.WithRetryPolicy(queue.RetryPolicy{MaxAttempts: 2}))
		id := mustEnqueue(t, q, "kills workers")
		for i := 0; i < 2; i++ {
			mustClaim(t, q)
			clk.Advance(time.Second) // never acked
		}
		if _, err := q.Claim(); !errors.Is(err, queue.ErrEmpty) { // reaps
			t.Fatalf("Claim = %v", err)
		}
		dead, _ := q.Dead()
		if len(dead) != 1 || dead[0].Task.ID != id || dead[0].Reason != queue.FailLeaseExpired {
			t.Fatalf("Dead = %+v", dead)
		}
	})

	t.Run("DeadLetterLeaseIsLost", func(t *testing.T) {
		q := newQ(t, queue.WithRetryPolicy(queue.RetryPolicy{MaxAttempts: 1}))
		mustEnqueue(t, q, "x")
		c := mustClaim(t, q)
		if err := q.Nack(c.Lease); err != nil {
			t.Fatal(err)
		}
		if err := q.Ack(c.Lease); !errors.Is(err, queue.ErrLeaseLost) {
			t.Fatalf("Ack of a dead task = %v", err)
		}
	})

	t.Run("RequeueAndDeleteDead", func(t *testing.T) {
		q := newQ(t, queue.WithRetryPolicy(queue.RetryPolicy{MaxAttempts: 1}))
		a := mustEnqueue(t, q, "a")
		b := mustEnqueue(t, q, "b")
		for i := 0; i < 2; i++ {
			if err := q.Nack(mustClaim(t, q).Lease); err != nil {
				t.Fatal(err)
			}
		}
		if s := mustStats(t, q); s.Dead != 2 {
			t.Fatalf("Stats = %+v", s)
		}
		if err := q.Requeue(a); err != nil {
			t.Fatal(err)
		}
		c := mustClaim(t, q)
		if c.Task.ID != a || c.Task.Attempts != 1 {
			t.Fatalf("requeued claim = %s attempt %d, want %s attempt 1", c.Task.ID, c.Task.Attempts, a)
		}
		if err := q.Ack(c.Lease); err != nil {
			t.Fatal(err)
		}
		if err := q.DeleteDead(b); err != nil {
			t.Fatal(err)
		}
		if s := mustStats(t, q); s != (queue.Stats{Done: 1}) {
			t.Fatalf("Stats = %+v", s)
		}
		for _, id := range []queue.TaskID{a, b, "t-99999999"} {
			if err := q.Requeue(id); !errors.Is(err, queue.ErrNotFound) {
				t.Fatalf("Requeue(%s) = %v, want ErrNotFound", id, err)
			}
			if err := q.DeleteDead(id); !errors.Is(err, queue.ErrNotFound) {
				t.Fatalf("DeleteDead(%s) = %v, want ErrNotFound", id, err)
			}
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
