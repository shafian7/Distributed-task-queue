// Package e2e runs the real broker, sink and worker binaries as separate
// processes.
//
// Process safety: every process is started by this test through os/exec, its
// *exec.Cmd is kept in a registry, and signals go only to those exact PIDs via
// cmd.Process. Nothing is ever signalled by name or pattern.
package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"dtq/broker"
	"dtq/sink"
)

type binaries struct{ broker, sink, worker string }

// buildBinaries compiles cmd/broker, cmd/sink and cmd/worker into a temp dir.
func buildBinaries(t *testing.T) binaries {
	t.Helper()
	_, thisFile, _, _ := runtime.Caller(0)
	root := filepath.Dir(filepath.Dir(thisFile))
	dir := t.TempDir()
	for _, name := range []string{"broker", "sink", "worker"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(dir, name), "./cmd/"+name)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", name, err, out)
		}
	}
	return binaries{
		broker: filepath.Join(dir, "broker"),
		sink:   filepath.Join(dir, "sink"),
		worker: filepath.Join(dir, "worker"),
	}
}

// procs is the registry of every process this test started.
type procs struct {
	mu     sync.Mutex
	byPID  map[int]*exec.Cmd
	killed map[int]bool // PIDs this test SIGKILLed
}

func newProcs(t *testing.T) *procs {
	p := &procs{byPID: map[int]*exec.Cmd{}, killed: map[int]bool{}}
	// Whatever happens, leave nothing running: SIGKILL every PID we started
	// that is still registered. Only those PIDs, never a name match.
	t.Cleanup(func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		for pid, cmd := range p.byPID {
			_ = cmd.Process.Signal(syscall.SIGKILL)
			_ = cmd.Wait()
			delete(p.byPID, pid)
		}
	})
	return p
}

func (p *procs) start(t *testing.T, cmd *exec.Cmd) int {
	t.Helper()
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", cmd.Path, err)
	}
	pid := cmd.Process.Pid
	p.mu.Lock()
	p.byPID[pid] = cmd
	p.mu.Unlock()
	return pid
}

// signal sends sig to a PID we started and waits for it to exit.
func (p *procs) signal(t *testing.T, pid int, sig syscall.Signal) {
	t.Helper()
	p.mu.Lock()
	cmd, ok := p.byPID[pid]
	p.mu.Unlock()
	if !ok {
		t.Fatalf("refusing to signal pid %d: not started by this test", pid)
	}
	if err := cmd.Process.Signal(sig); err != nil {
		t.Fatalf("signal %v to pid %d: %v", sig, pid, err)
	}
	_ = cmd.Wait()
	p.mu.Lock()
	delete(p.byPID, pid)
	if sig == syscall.SIGKILL {
		p.killed[pid] = true
	}
	p.mu.Unlock()
}

// startServer runs a server binary and returns its PID and URL, read from
// the JSON log line whose msg is listening (it carries the bound address).
func startServer(t *testing.T, ps *procs, listening string, bin string, args ...string) (int, string) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	pid := ps.start(t, cmd)
	addrC := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			var line struct{ Msg, Addr string }
			if json.Unmarshal(sc.Bytes(), &line) == nil && line.Msg == listening {
				addrC <- line.Addr
			}
		}
	}()
	select {
	case addr := <-addrC:
		return pid, "http://" + addr
	case <-time.After(15 * time.Second):
		t.Fatalf("%s did not start listening", bin)
	}
	return 0, ""
}

func startBroker(t *testing.T, ps *procs, bin, dataDir string, extra ...string) (int, string) {
	args := append([]string{"-addr", "127.0.0.1:0", "-data", filepath.Join(dataDir, "queue.log"),
		"-visibility", "1s", "-reap-interval", "100ms"}, extra...)
	return startServer(t, ps, "broker listening", bin, args...)
}

func startSink(t *testing.T, ps *procs, bin, dataDir string) (int, string) {
	return startServer(t, ps, "sink listening", bin, "-addr", "127.0.0.1:0",
		"-data", filepath.Join(dataDir, "sink.log"))
}

func startWorker(t *testing.T, ps *procs, bin, brokerURL, sinkURL string, logTo io.Writer) int {
	t.Helper()
	cmd := exec.Command(bin, "-broker", brokerURL, "-sink", sinkURL, "-concurrency", "2", "-poll", "10ms")
	cmd.Stderr = logTo
	return ps.start(t, cmd)
}

// Workers are SIGKILLed mid-run and replaced. Every task must complete
// (at-least-once) and its side effect must exist exactly once in the sink
// (at-most-once), so effectively once. Each retry the sink absorbed must be
// of an effect first applied by a killed worker: the crash landed between the
// effect and the ack (window W2), and the idempotency key made it harmless.
func TestWorkersKilledMidRun(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-process test")
	}
	const (
		tasks   = 300
		workers = 4
		kills   = 6
	)
	seed := time.Now().UnixNano()
	rng := rand.New(rand.NewSource(seed))
	t.Logf("seed %d", seed)

	bin := buildBinaries(t)
	dir := t.TempDir()
	var workerLogs strings.Builder
	logs := &syncWriter{w: &workerLogs}
	ps := newProcs(t)

	// Real retry settings, but enough attempts that kills alone can never
	// dead-letter a task: each kill costs a task at most one attempt.
	brokerPID, url := startBroker(t, ps, bin.broker, dir, "-max-attempts", fmt.Sprint(kills+4),
		"-backoff-base", "100ms", "-backoff-max", "500ms", "-backoff-jitter", "0.5")
	sinkPID, sinkURL := startSink(t, ps, bin.sink, dir)
	client := broker.NewClient(url, nil)
	defer client.Close()
	for i := 0; i < tasks; i++ {
		p, _ := json.Marshal(map[string]int{"work_ms": 20 + rng.Intn(40)})
		if _, err := client.Enqueue(p); err != nil {
			t.Fatal(err)
		}
	}

	var live []int
	for i := 0; i < workers; i++ {
		live = append(live, startWorker(t, ps, bin.worker, url, sinkURL, logs))
	}

	// Chaos: kill a random live worker, start a replacement, repeat.
	for k := 0; k < kills; k++ {
		time.Sleep(time.Duration(150+rng.Intn(150)) * time.Millisecond)
		i := rng.Intn(len(live))
		victim := live[i]
		ps.signal(t, victim, syscall.SIGKILL)
		live[i] = startWorker(t, ps, bin.worker, url, sinkURL, logs)
		t.Logf("kill %d: SIGKILL pid %d, replaced by pid %d", k+1, victim, live[i])
	}

	// Everything completes; lost leases come back after the 1s timeout.
	deadline := time.Now().Add(60 * time.Second)
	for {
		st, err := client.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if st.Done+st.Dead == tasks {
			if st.Dead != 0 || st.Pending != 0 || st.Delayed != 0 || st.InFlight != 0 {
				t.Fatalf("done but stats %+v", st)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %+v\nworker logs:\n%s", st, logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Clean shutdown of the workers, by exact PID. The sink stays up to be
	// verified.
	for _, pid := range live {
		ps.signal(t, pid, syscall.SIGTERM)
	}
	ps.signal(t, brokerPID, syscall.SIGTERM)

	// --- Verify, from the sink ---
	sc := sink.NewClient(sinkURL, nil)
	defer sc.Close()
	ctx := context.Background()
	effects, err := sc.Effects(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := sc.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ps.signal(t, sinkPID, syscall.SIGTERM)

	byTask := map[string]effectValue{}
	for _, e := range effects {
		if _, dup := byTask[e.Key]; dup {
			t.Errorf("%s: side effect applied twice", e.Key)
		}
		byTask[e.Key] = parseEffect(t, e.Value)
	}
	for i := 1; i <= tasks; i++ {
		id := fmt.Sprintf("t-%08d", i)
		if _, ok := byTask[id]; !ok {
			t.Errorf("%s: no side effect (lost task)", id)
		}
	}
	if len(byTask) != tasks {
		t.Errorf("%d tasks have effects, want %d", len(byTask), tasks)
	}

	// Retries the sink turned away. The worker logs each one with the
	// original effect. The queue may only have redelivered that task if the
	// original attempt was never acked: its worker was killed, or it reported
	// the attempt failed, its lease lost, or its ack failed (a lease can
	// expire without a kill if renewal is starved of CPU).
	type attempt struct {
		pid  int
		task string
	}
	unacked := map[attempt]bool{}
	for _, line := range strings.Split(logs.String(), "\n") {
		var l struct {
			Msg, Task string
			PID       int
		}
		if json.Unmarshal([]byte(line), &l) != nil {
			continue
		}
		switch l.Msg {
		case "task failed, will retry", "lease lost; result discarded", "ack failed; task may be redelivered":
			unacked[attempt{l.PID, l.Task}] = true
		}
	}
	absorbed := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		var l struct{ Msg, Task, Original string }
		if json.Unmarshal([]byte(line), &l) != nil || l.Msg != "effect already applied; acking" {
			continue
		}
		absorbed++
		orig := parseEffect(t, []byte(l.Original))
		if !ps.killed[orig.pid] && !unacked[attempt{orig.pid, l.Task}] {
			t.Errorf("%s: retry absorbed, but pid %d, which applied the effect, was not killed and "+
				"never reported its attempt unacked\n%s", l.Task, orig.pid, linesAbout(logs.String(), l.Task))
		}
	}
	if uint64(absorbed) != stats.Duplicates {
		t.Errorf("workers logged %d absorbed retries, sink counted %d", absorbed, stats.Duplicates)
	}

	laterAttempt := 0
	for _, v := range byTask {
		if v.attempt > 1 {
			laterAttempt++
		}
	}
	if laterAttempt+absorbed == 0 {
		t.Errorf("no task was redelivered; kills never caught a worker mid-task")
	}
	t.Logf("%d tasks, %d kills: %d effects; %d tasks finished on a later attempt (killed before the effect), "+
		"%d retries absorbed by the sink (killed between effect and ack, W2)",
		tasks, kills, len(effects), laterAttempt, absorbed)
}

type effectValue struct{ attempt, pid int }

// parseEffect reads the demo handler's effect value, "attempt pid".
func parseEffect(t *testing.T, v []byte) effectValue {
	t.Helper()
	var e effectValue
	if _, err := fmt.Sscanf(string(v), "%d %d", &e.attempt, &e.pid); err != nil {
		t.Fatalf("bad effect value %q: %v", v, err)
	}
	return e
}

// syncWriter lets several child processes share one log buffer.
type syncWriter struct {
	mu sync.Mutex
	w  *strings.Builder
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func (s *syncWriter) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.String()
}

// linesAbout returns the log lines that mention task, for failure messages.
func linesAbout(logs, task string) string {
	var out []string
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, `"`+task+`"`) {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}
