package queue

import (
	"sync"
	"testing"
	"time"
)

func mustEnqueue(t *testing.T, q Queue, payload string) TaskID {
	t.Helper()
	id, err := q.Enqueue([]byte(payload))
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	return id
}

func mustClaim(t *testing.T, q Queue) Claimed {
	t.Helper()
	c, err := q.Claim()
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return c
}

func mustStats(t testing.TB, q interface{ Stats() (Stats, error) }) Stats {
	t.Helper()
	s, err := q.Stats()
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	return s
}

// fakeClock is a hand-driven clock for lease tests.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}
