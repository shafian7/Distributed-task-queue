// Package e2e runs the real broker and worker binaries as separate processes.
//
// Process safety: every process is started by this test through os/exec, its
// *exec.Cmd is kept in a registry, and signals go only to those exact PIDs via
// cmd.Process. Nothing is ever signalled by name or pattern.
package e2e

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"dtq/broker"
	"dtq/queue"
)

// buildBinaries compiles cmd/broker and cmd/worker into a temp dir.
func buildBinaries(t *testing.T) (brokerBin, workerBin string) {
	t.Helper()
	_, thisFile, _, _ := runtime.Caller(0)
	root := filepath.Dir(filepath.Dir(thisFile))
	dir := t.TempDir()
	for _, name := range []string{"broker", "worker"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(dir, name), "./cmd/"+name)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", name, err, out)
		}
	}
	return filepath.Join(dir, "broker"), filepath.Join(dir, "worker")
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

// startBroker runs the broker binary and returns its PID and URL, read from
// its "broker listening" log line.
func startBroker(t *testing.T, ps *procs, bin, dataDir string) (int, string) {
	t.Helper()
	cmd := exec.Command(bin, "-addr", "127.0.0.1:0", "-data", filepath.Join(dataDir, "queue.log"),
		"-visibility", "1s", "-reap-interval", "100ms")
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
			if json.Unmarshal(sc.Bytes(), &line) == nil && line.Msg == "broker listening" {
				addrC <- line.Addr
			}
		}
	}()
	select {
	case addr := <-addrC:
		return pid, "http://" + addr
	case <-time.After(15 * time.Second):
		t.Fatal("broker did not start listening")
	}
	return 0, ""
}

func startWorker(t *testing.T, ps *procs, bin, url, effects string, logTo io.Writer) int {
	t.Helper()
	cmd := exec.Command(bin, "-broker", url, "-concurrency", "2", "-effects", effects, "-poll", "10ms")
	cmd.Stderr = logTo
	return ps.start(t, cmd)
}

type effect struct {
	task    string
	attempt int
	pid     int
}

func readEffects(t *testing.T, path string) []effect {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []effect
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var e effect
		if _, err := fmt.Sscanf(line, "%s %d %d", &e.task, &e.attempt, &e.pid); err != nil {
			t.Fatalf("bad effect line %q: %v", line, err)
		}
		out = append(out, e)
	}
	return out
}

// Workers are SIGKILLed mid-run and replaced. Every task must still complete
// (at-least-once), killed workers' tasks must be redelivered, and any
// duplicate side effect must trace back to a killed worker: the crash landed
// between the effect and the ack (window W2). Phase 4 removes those.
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

	brokerBin, workerBin := buildBinaries(t)
	dir := t.TempDir()
	effects := filepath.Join(dir, "effects.log")
	var workerLogs strings.Builder
	logs := &syncWriter{w: &workerLogs}
	ps := newProcs(t)

	brokerPID, url := startBroker(t, ps, brokerBin, dir)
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
		live = append(live, startWorker(t, ps, workerBin, url, effects, logs))
	}

	// Chaos: kill a random live worker, start a replacement, repeat.
	for k := 0; k < kills; k++ {
		time.Sleep(time.Duration(150+rng.Intn(150)) * time.Millisecond)
		i := rng.Intn(len(live))
		victim := live[i]
		ps.signal(t, victim, syscall.SIGKILL)
		live[i] = startWorker(t, ps, workerBin, url, effects, logs)
		t.Logf("kill %d: SIGKILL pid %d, replaced by pid %d", k+1, victim, live[i])
	}

	// Everything completes; lost leases come back after the 1s timeout.
	deadline := time.Now().Add(60 * time.Second)
	for {
		st, err := client.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if st.Done == tasks {
			if st.Pending != 0 || st.InFlight != 0 {
				t.Fatalf("done but stats %+v", st)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %+v\nworker logs:\n%s", st, logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Clean shutdown, by exact PID.
	for _, pid := range live {
		ps.signal(t, pid, syscall.SIGTERM)
	}
	ps.signal(t, brokerPID, syscall.SIGTERM)

	// --- Verify ---
	all := readEffects(t, effects)
	byTask := map[string][]effect{}
	for _, e := range all {
		byTask[e.task] = append(byTask[e.task], e)
	}
	for i := 1; i <= tasks; i++ {
		id := string(queue.TaskID(fmt.Sprintf("t-%08d", i)))
		if len(byTask[id]) == 0 {
			t.Errorf("%s: no side effect recorded (lost task)", id)
		}
	}
	if len(byTask) != tasks {
		t.Errorf("%d distinct tasks have effects, want %d", len(byTask), tasks)
	}

	redelivered, duplicates := 0, 0
	for id, es := range byTask {
		for _, e := range es {
			if e.attempt > 1 {
				redelivered++
				break
			}
		}
		if len(es) > 1 {
			duplicates++
			fromKilled := false
			for _, e := range es {
				fromKilled = fromKilled || ps.killed[e.pid]
			}
			if !fromKilled {
				t.Errorf("%s has %d effects, none from a killed worker: %+v", id, len(es), es)
			}
		}
	}
	if redelivered == 0 {
		t.Errorf("no task finished on a later attempt; kills never caught a worker mid-task")
	}
	t.Logf("%d tasks, %d kills: %d effects total, %d tasks redelivered, %d with duplicate effects (W2 window; fixed in phase 4)",
		tasks, kills, len(all), redelivered, duplicates)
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
