package main

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dtq/broker"
	"dtq/queue"
)

// startBroker runs the real broker loop on a random port.
func startBroker(t *testing.T, cfg config) (client *broker.Client, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	addrC := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(a string) { addrC <- a })
	}()
	select {
	case addr := <-addrC:
		c := broker.NewClient("http://"+addr, nil)
		return c, func() error { c.Close(); cancel(); return <-done }
	case err := <-done:
		cancel()
		t.Fatalf("broker exited at startup: %v", err)
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("broker did not start")
	}
	return nil, nil
}

func testConfig(t *testing.T) config {
	return config{
		addr:            "127.0.0.1:0",
		dataPath:        filepath.Join(t.TempDir(), "sub", "queue.log"), // dir is created
		visibility:      time.Minute,
		reapInterval:    20 * time.Millisecond,
		compactInterval: 0,
	}
}

// Work survives a clean broker restart.
func TestBrokerRestartKeepsQueue(t *testing.T) {
	cfg := testConfig(t)
	c, stop := startBroker(t, cfg)
	for _, p := range []string{"a", "b", "c"} {
		if _, err := c.Enqueue([]byte(p)); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := c.Claim()
	if err != nil {
		t.Fatal(err)
	}
	if err := stop(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	c, stop = startBroker(t, cfg)
	defer stop()
	// The lease taken before the restart is still good: a worker that kept
	// running across a broker restart can finish its task.
	if err := c.Ack(claimed.Lease); err != nil {
		t.Fatalf("Ack across broker restart: %v", err)
	}
	st, err := c.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st != (queue.Stats{Pending: 2, Done: 1}) {
		t.Fatalf("Stats = %+v", st)
	}
}

// The housekeeping loop returns expired leases without anyone calling Claim.
func TestBrokerReapsInBackground(t *testing.T) {
	cfg := testConfig(t)
	cfg.visibility = 100 * time.Millisecond
	c, stop := startBroker(t, cfg)
	defer stop()
	if _, err := c.Enqueue([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Claim(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st, err := c.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if st.Pending == 1 && st.InFlight == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("expired lease was never reaped")
}

func TestBrokerCompactsInBackground(t *testing.T) {
	cfg := testConfig(t)
	cfg.compactInterval = 50 * time.Millisecond
	cfg.compactMinBytes = 1 // always eligible
	c, stop := startBroker(t, cfg)
	for i := 0; i < 50; i++ {
		c.Enqueue([]byte("payload"))
		cl, err := c.Claim()
		if err != nil {
			t.Fatal(err)
		}
		c.Ack(cl.Lease)
	}
	time.Sleep(300 * time.Millisecond)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	d, err := queue.OpenDisk(cfg.dataPath)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if d.Recovery().Records > 5 {
		t.Fatalf("log still holds %d records after compaction", d.Recovery().Records)
	}
	if st, _ := d.Stats(); st.Done != 50 {
		t.Fatalf("Done = %d, want 50", st.Done)
	}
}

// The retry flags reach the queue: a task nacked MaxAttempts times lands in
// the DLQ, and the DLQ survives a broker restart.
func TestBrokerRetryPolicy(t *testing.T) {
	cfg := testConfig(t)
	cfg.retry = queue.RetryPolicy{MaxAttempts: 2}
	c, stop := startBroker(t, cfg)
	id, err := c.Enqueue([]byte("poison"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		cl, err := c.Claim()
		if err != nil {
			t.Fatalf("claim %d: %v", i+1, err)
		}
		if err := c.Nack(cl.Lease); err != nil {
			t.Fatal(err)
		}
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	c, stop = startBroker(t, cfg)
	defer stop()
	dead, err := c.Dead()
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) != 1 || dead[0].Task.ID != id || dead[0].Task.Attempts != 2 || dead[0].Reason != queue.FailNacked {
		t.Fatalf("Dead() = %+v", dead)
	}
}

func TestBrokerRejectsBadRetryPolicy(t *testing.T) {
	cfg := testConfig(t)
	cfg.retry = queue.RetryPolicy{BaseDelay: time.Minute, MaxDelay: time.Second}
	err := run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	if err == nil || !strings.Contains(err.Error(), "MaxDelay") {
		t.Fatalf("run = %v, want a MaxDelay error", err)
	}
}
