package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"dtq/broker"
	"dtq/queue"
	"dtq/sink"
)

type env struct {
	q       queue.Queue
	effects *sink.Store
	cfg     config
}

func newEnv(t *testing.T) env {
	t.Helper()
	q := queue.NewMemory()
	qs := httptest.NewServer(broker.NewServer(q, nil))
	st, err := sink.Open(filepath.Join(t.TempDir(), "sink.log"))
	if err != nil {
		t.Fatal(err)
	}
	ss := httptest.NewServer(sink.NewServer(st, nil))
	t.Cleanup(func() { qs.Close(); ss.Close(); st.Close() })
	return env{q: q, effects: st, cfg: config{brokerURL: qs.URL, sinkURL: ss.URL, concurrency: 4, poll: 5 * time.Millisecond}}
}

func payload(d demoTask) []byte { b, _ := json.Marshal(d); return b }

// runUntilDone runs the real worker program until the queue reports done
// tasks, then stops it cleanly.
func runUntilDone(t *testing.T, e env, done int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan error, 1)
	go func() { exited <- run(ctx, e.cfg, slog.New(slog.NewTextHandler(io.Discard, nil))) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		st, _ := e.q.Stats()
		if st.Done == done {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("not all tasks done: %+v", st)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-exited; err != nil {
		t.Fatal(err)
	}
}

// Every task's effect lands in the sink exactly once, and a task told to fail
// twice applies its effect on the third attempt.
func TestWorkerProgramAppliesEffects(t *testing.T) {
	e := newEnv(t)
	for i := 0; i < 20; i++ {
		e.q.Enqueue(payload(demoTask{WorkMS: 1}))
	}
	flaky, _ := e.q.Enqueue(payload(demoTask{FailAttempts: 2}))
	runUntilDone(t, e, 21)

	effects, _ := e.effects.Effects()
	if len(effects) != 21 {
		t.Fatalf("%d effects, want 21", len(effects))
	}
	got, ok, _ := e.effects.Get(string(flaky))
	if !ok || !strings.HasPrefix(string(got.Value), "3 ") {
		t.Fatalf("flaky task's effect = %q, want attempt 3", got.Value)
	}
	if st, _ := e.effects.Stats(); st.Duplicates != 0 {
		t.Fatalf("Duplicates = %d with no crashes", st.Duplicates)
	}
}

// Window W2, staged: a previous attempt applied the effect and died before
// acking. The redelivered task must be acked without a second effect.
func TestWorkerAcksAlreadyAppliedTask(t *testing.T) {
	e := newEnv(t)
	id, _ := e.q.Enqueue(payload(demoTask{}))
	// Attempt 1 claims, performs its effect, and "dies": no ack.
	c, err := e.q.Claim()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.effects.Apply(string(id), []byte("1 99999")); err != nil {
		t.Fatal(err)
	}
	// Its lease is abandoned; hand the task back as expiry would.
	if err := e.q.Nack(c.Lease); err != nil {
		t.Fatal(err)
	}

	runUntilDone(t, e, 1)
	got, _, _ := e.effects.Get(string(id))
	if string(got.Value) != "1 99999" {
		t.Fatalf("effect = %q, want the first attempt's", got.Value)
	}
	if st, _ := e.effects.Stats(); st.Keys != 1 || st.Duplicates != 1 {
		t.Fatalf("sink stats = %+v, want 1 key and 1 absorbed retry", st)
	}
}

// With chaos on at probability 1, every task stalls at all three crash
// points, in order, and after_effect says whether this attempt applied the
// effect.
func TestWorkerChaosPoints(t *testing.T) {
	e := newEnv(t)
	e.cfg.concurrency = 1
	e.cfg.chaosProb = 1
	e.cfg.chaosStall = time.Millisecond
	e.cfg.chaosSeed = 1
	id, _ := e.q.Enqueue(payload(demoTask{}))
	// Pretend a crashed attempt already applied a second task's effect.
	id2, _ := e.q.Enqueue(payload(demoTask{}))
	if _, err := e.effects.Apply(string(id2), []byte("1 99")); err != nil {
		t.Fatal(err)
	}

	var buf syncBuffer
	ctx, cancel := context.WithCancel(context.Background())
	exited := make(chan error, 1)
	go func() { exited <- run(ctx, e.cfg, slog.New(slog.NewJSONHandler(&buf, nil))) }()
	deadline := time.Now().Add(10 * time.Second)
	for st, _ := e.q.Stats(); st.Done != 2; st, _ = e.q.Stats() {
		if time.Now().After(deadline) {
			t.Fatalf("not done: %+v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-exited; err != nil {
		t.Fatal(err)
	}

	got := map[queue.TaskID][]string{}
	for _, line := range strings.Split(buf.String(), "\n") {
		var l struct {
			Msg, Point string
			Task       queue.TaskID
			Applied    bool
		}
		if json.Unmarshal([]byte(line), &l) != nil || l.Msg != "chaos point" {
			continue
		}
		got[l.Task] = append(got[l.Task], fmt.Sprintf("%s:%v", l.Point, l.Applied))
	}
	want := map[queue.TaskID][]string{
		id:  {"after_claim:false", "after_effect:true", "after_ack:true"},
		id2: {"after_claim:false", "after_effect:false", "after_ack:true"},
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("chaos points = %v, want %v", got, want)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
