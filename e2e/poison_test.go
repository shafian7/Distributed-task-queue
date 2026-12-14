package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"
	"time"

	"dtq/broker"
	"dtq/queue"
	"dtq/sink"
)

// Poison tasks, through real broker, sink and worker processes. A task that
// always fails must end up in the dead-letter queue after exactly
// max-attempts tries, spaced by the backoff, without holding up healthy
// tasks or producing a side effect. A task that succeeds on its last allowed
// attempt must not be dead-lettered. The DLQ must survive a broker SIGKILL,
// and requeue and delete must work on it.
func TestPoisonTasksAreDeadLettered(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-process test")
	}
	const (
		healthy     = 30
		maxAttempts = 3
		base        = 300 * time.Millisecond
	)
	bin := buildBinaries(t)
	dir := t.TempDir()
	var workerLogs strings.Builder
	logs := &syncWriter{w: &workerLogs}
	ps := newProcs(t)

	// No jitter, so the minimum spacing between attempts is exact.
	retryFlags := []string{"-max-attempts", fmt.Sprint(maxAttempts),
		"-backoff-base", base.String(), "-backoff-max", "10s", "-backoff-jitter", "0"}
	brokerPID, url := startBroker(t, ps, bin.broker, dir, retryFlags...)
	sinkPID, sinkURL := startSink(t, ps, bin.sink, dir)
	client := broker.NewClient(url, nil)

	enqueue := func(c *broker.Client, spec map[string]int) queue.TaskID {
		p, _ := json.Marshal(spec)
		id, err := c.Enqueue(p)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	poison := []queue.TaskID{
		enqueue(client, map[string]int{"fail_attempts": 1000}),
		enqueue(client, map[string]int{"fail_attempts": 1000}),
	}
	lastChance := enqueue(client, map[string]int{"fail_attempts": maxAttempts - 1})
	var good []queue.TaskID
	for i := 0; i < healthy; i++ {
		good = append(good, enqueue(client, map[string]int{"work_ms": 10}))
	}
	total := healthy + len(poison) + 1

	var workers []int
	for i := 0; i < 2; i++ {
		workers = append(workers, startWorker(t, ps, bin.worker, url, sinkURL, logs))
	}

	deadline := time.Now().Add(60 * time.Second)
	var st queue.Stats
	for {
		var err error
		if st, err = client.Stats(); err != nil {
			t.Fatal(err)
		}
		if st.Done+st.Dead == total {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %+v\nworker logs:\n%s", st, logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	if want := (queue.Stats{Done: total - len(poison), Dead: len(poison)}); st != want {
		t.Fatalf("Stats = %+v, want %+v", st, want)
	}
	for _, pid := range workers {
		ps.signal(t, pid, syscall.SIGTERM)
	}

	// The DLQ holds exactly the poison tasks, each tried maxAttempts times.
	checkDead := func(c *broker.Client) {
		t.Helper()
		dead, err := c.Dead()
		if err != nil {
			t.Fatal(err)
		}
		if len(dead) != len(poison) {
			t.Fatalf("DLQ has %d tasks, want %d: %+v", len(dead), len(poison), dead)
		}
		// Listed by time of death, which the two poison tasks may share in
		// either order.
		isPoison := map[queue.TaskID]bool{poison[0]: true, poison[1]: true}
		for _, d := range dead {
			if !isPoison[d.Task.ID] || d.Task.Attempts != maxAttempts || d.Reason != queue.FailNacked {
				t.Errorf("DLQ entry %s: %d attempts, %v; want a poison task, %d attempts, nacked",
					d.Task.ID, d.Task.Attempts, d.Reason, maxAttempts)
			}
			delete(isPoison, d.Task.ID)
		}
	}
	checkDead(client)

	// Each poison task failed exactly maxAttempts times, and the gap after
	// failure n was at least base·2^(n−1): the backoff was honored.
	failures := map[queue.TaskID][]time.Time{}
	for _, line := range strings.Split(logs.String(), "\n") {
		var l struct {
			Time    time.Time
			Msg     string
			Task    queue.TaskID
			Attempt int
		}
		if json.Unmarshal([]byte(line), &l) != nil || l.Msg != "task failed, will retry" {
			continue
		}
		if got := len(failures[l.Task]) + 1; l.Attempt != got {
			t.Errorf("%s: failure logged for attempt %d, want %d", l.Task, l.Attempt, got)
		}
		failures[l.Task] = append(failures[l.Task], l.Time)
	}
	for _, id := range poison {
		times := failures[id]
		if len(times) != maxAttempts {
			t.Fatalf("%s failed %d times, want %d", id, len(times), maxAttempts)
		}
		for n := 1; n < len(times); n++ {
			want := base << (n - 1)
			if gap := times[n].Sub(times[n-1]); gap < want {
				t.Errorf("%s: attempt %d came %v after attempt %d failed, want at least %v", id, n+1, gap, n, want)
			}
		}
	}
	if n := len(failures[lastChance]); n != maxAttempts-1 {
		t.Errorf("last-chance task failed %d times, want %d", n, maxAttempts-1)
	}

	// Side effects: one for every task that completed, none for poison.
	sc := sink.NewClient(sinkURL, nil)
	defer sc.Close()
	effects, err := sc.Effects(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	byTask := map[queue.TaskID]effectValue{}
	for _, e := range effects {
		byTask[queue.TaskID(e.Key)] = parseEffect(t, e.Value)
	}
	for _, id := range good {
		if _, ok := byTask[id]; !ok {
			t.Errorf("%s: healthy task has no side effect", id)
		}
	}
	if e, ok := byTask[lastChance]; !ok || e.attempt != maxAttempts {
		t.Errorf("last-chance task: effect %+v (present %v), want one from attempt %d", e, ok, maxAttempts)
	}
	for _, id := range poison {
		if _, ok := byTask[id]; ok {
			t.Errorf("%s: dead-lettered task has a side effect", id)
		}
	}
	if len(effects) != total-len(poison) {
		t.Errorf("%d effects, want %d", len(effects), total-len(poison))
	}
	ps.signal(t, sinkPID, syscall.SIGTERM)

	// The DLQ is durable: SIGKILL the broker and start a new one on the same
	// log.
	client.Close()
	ps.signal(t, brokerPID, syscall.SIGKILL)
	_, url = startBroker(t, ps, bin.broker, dir, retryFlags...)
	client = broker.NewClient(url, nil)
	defer client.Close()
	checkDead(client)

	// Requeue gives a dead task a fresh set of attempts; delete discards one.
	if err := client.Requeue(poison[0]); err != nil {
		t.Fatal(err)
	}
	cl, err := client.Claim()
	if err != nil {
		t.Fatal(err)
	}
	if cl.Task.ID != poison[0] || cl.Task.Attempts != 1 {
		t.Fatalf("after requeue, claimed %s attempt %d; want %s attempt 1", cl.Task.ID, cl.Task.Attempts, poison[0])
	}
	if err := client.Ack(cl.Lease); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteDead(poison[1]); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteDead(poison[1]); !errors.Is(err, queue.ErrNotFound) {
		t.Fatalf("second DeleteDead = %v, want ErrNotFound", err)
	}
	if st, err := client.Stats(); err != nil || st != (queue.Stats{Done: total - 1}) {
		t.Fatalf("Stats = %+v, %v; want Done %d only", st, err, total-1)
	}
}
