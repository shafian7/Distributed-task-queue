package main

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"dtq/sink"
)

func startSink(t *testing.T, cfg config) (c *sink.Client, stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	addrC := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), func(a string) { addrC <- a })
	}()
	select {
	case addr := <-addrC:
		c := sink.NewClient("http://"+addr, nil)
		return c, func() error { c.Close(); cancel(); return <-done }
	case err := <-done:
		cancel()
		t.Fatalf("sink exited at startup: %v", err)
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("sink did not start")
	}
	return nil, nil
}

// Applied keys survive a restart and still dedupe afterwards.
func TestSinkRestartKeepsEffects(t *testing.T) {
	cfg := config{addr: "127.0.0.1:0", dataPath: filepath.Join(t.TempDir(), "sub", "sink.log")}
	ctx := context.Background()
	c, stop := startSink(t, cfg)
	if r, err := c.Apply(ctx, "t1", []byte("a")); err != nil || !r.Applied {
		t.Fatalf("Apply = %+v, %v", r, err)
	}
	if err := stop(); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	c, stop = startSink(t, cfg)
	defer stop()
	r, err := c.Apply(ctx, "t1", []byte("b"))
	if err != nil || r.Applied || string(r.Effect.Value) != "a" {
		t.Fatalf("Apply after restart = %+v, %v", r, err)
	}
}
