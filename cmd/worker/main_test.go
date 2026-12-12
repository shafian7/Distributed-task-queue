package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dtq/broker"
	"dtq/queue"
)

// Runs the real worker program against an in-process broker: every task's
// side effect is recorded, and a task told to fail twice succeeds on the
// third attempt with exactly one effect.
func TestWorkerProgramRecordsEffects(t *testing.T) {
	q := queue.NewMemory()
	srv := httptest.NewServer(broker.NewServer(q, nil))
	defer srv.Close()

	payload := func(d demoTask) []byte { b, _ := json.Marshal(d); return b }
	for i := 0; i < 20; i++ {
		q.Enqueue(payload(demoTask{WorkMS: 1}))
	}
	flaky, _ := q.Enqueue(payload(demoTask{FailAttempts: 2}))

	effects := filepath.Join(t.TempDir(), "effects.log")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, config{brokerURL: srv.URL, concurrency: 4, effectsPath: effects, poll: 5 * time.Millisecond},
			slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()

	deadline := time.Now().Add(10 * time.Second)
	for {
		st, _ := q.Stats()
		if st.Done == 21 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not all tasks done: %+v", st)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(effects)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 21 {
		t.Fatalf("%d effect lines, want 21", len(lines))
	}
	perTask := map[string]int{}
	for _, l := range lines {
		f := strings.Fields(l)
		if len(f) != 3 {
			t.Fatalf("malformed effect line %q", l)
		}
		perTask[f[0]]++
		if f[0] == string(flaky) && f[1] != "3" {
			t.Fatalf("flaky task's effect on attempt %s, want 3", f[1])
		}
	}
	for id, n := range perTask {
		if n != 1 {
			t.Fatalf("%s has %d effects", id, n)
		}
	}
}
