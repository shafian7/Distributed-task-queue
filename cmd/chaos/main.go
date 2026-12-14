// Command chaos runs the chaos harness: it starts a broker, a sink and a pool
// of workers as its own child processes, feeds the queue, and attacks the
// system until every task is done or dead-lettered. Then it checks the
// effectively-once invariant with chaos.Verify and prints a JSON report. It
// exits 1 if any invariant was violated.
//
// Attacks:
//
//   - Kill at a crash point. Workers run with -chaos-prob, so they sometimes
//     log "chaos point" and stall at after_claim, after_effect (the effect
//     is applied, the ack not yet sent) or after_ack. The harness reads the
//     line and SIGKILLs that exact worker while it is stalled.
//   - Random kill: SIGKILL a random worker at whatever it is doing.
//   - Freeze: SIGSTOP a worker for longer than a lease, then SIGCONT it. Its
//     leases expire and its tasks are redelivered; when it wakes it is a
//     zombie whose acks must be refused.
//   - Broker kill: SIGKILL the broker and restart it on the same log and
//     address, while the producer is still enqueueing (with retries under
//     idempotency keys) and workers are mid-task.
//
// Every killed worker is replaced. Every signal goes through chaos.Supervisor
// to a PID this harness started; nothing is ever signalled by name or
// pattern. Run it under Docker Compose (see compose.yaml) so that it is
// contained.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"dtq/broker"
	"dtq/chaos"
	"dtq/queue"
	"dtq/sink"
)

type config struct {
	binDir      string
	outDir      string
	tasks       int
	poison      int
	workers     int
	concurrency int
	seed        int64

	chaosProb   float64       // workers' chance of stalling at each crash point
	stall       time.Duration // how long a worker stalls there
	killProb    float64       // chance of killing a stalled worker once its point is covered
	interval    time.Duration // between random attacks
	freeze      time.Duration // how long a frozen worker stays stopped
	brokerKills int           // most broker kills per run
	produceOver time.Duration // spread enqueues over this long

	visibility  time.Duration
	maxAttempts int
	timeout     time.Duration
}

func main() {
	var cfg config
	flag.StringVar(&cfg.binDir, "bin", ".", "directory holding the broker, sink and worker binaries")
	flag.StringVar(&cfg.outDir, "out", "chaos-out", "each run writes its data, logs and report to a new run-* directory here")
	flag.IntVar(&cfg.tasks, "tasks", 500, "tasks to enqueue")
	flag.IntVar(&cfg.poison, "poison", 3, "how many of them always fail")
	flag.IntVar(&cfg.workers, "workers", 6, "worker processes")
	flag.IntVar(&cfg.concurrency, "concurrency", 2, "tasks per worker process")
	flag.Int64Var(&cfg.seed, "seed", 0, "random seed (0 = time-based); the report records it")
	flag.Float64Var(&cfg.chaosProb, "chaos-prob", 0.05, "workers' chance of stalling at each crash point")
	flag.DurationVar(&cfg.stall, "stall", 500*time.Millisecond, "how long a worker stalls at a crash point")
	flag.Float64Var(&cfg.killProb, "kill-prob", 0.5, "chance of killing a stalled worker (always, until each point is covered)")
	flag.DurationVar(&cfg.interval, "interval", 500*time.Millisecond, "time between random attacks")
	flag.DurationVar(&cfg.freeze, "freeze", 3*time.Second, "how long to SIGSTOP a worker (longer than -visibility)")
	flag.IntVar(&cfg.brokerKills, "broker-kills", 3, "most times to SIGKILL and restart the broker")
	flag.DurationVar(&cfg.produceOver, "produce-over", 5*time.Second, "spread enqueues over this long")
	flag.DurationVar(&cfg.visibility, "visibility", time.Second, "broker lease length")
	flag.IntVar(&cfg.maxAttempts, "max-attempts", 12, "broker -max-attempts")
	flag.DurationVar(&cfg.timeout, "timeout", 3*time.Minute, "give up if the queue has not drained by then")
	flag.Parse()

	rep, err := run(cfg, os.Stderr)
	if rep != nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		enc.Encode(rep)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(1)
	}
	if !rep.OK {
		os.Exit(1)
	}
}

// report is what the harness prints.
type report struct {
	OK         bool           `json:"ok"`
	Seed       int64          `json:"seed"`
	Duration   string         `json:"duration"`
	Counts     map[string]int `json:"counts"`
	Violations []string       `json:"violations"`
	Logs       string         `json:"logs"`
}

func (c config) validate() error {
	switch {
	case c.tasks < 1 || c.poison < 0 || c.poison > c.tasks:
		return errors.New("need 1 <= tasks and 0 <= poison <= tasks")
	case c.workers < 1 || c.concurrency < 1:
		return errors.New("need at least one worker and concurrency 1")
	case c.freeze <= c.visibility:
		return errors.New("-freeze must exceed -visibility, or frozen workers never lose their leases")
	case c.maxAttempts < 2:
		return errors.New("-max-attempts must be at least 2")
	}
	return nil
}

type harness struct {
	cfg    config
	dir    string // this run's directory
	sup    *chaos.Supervisor
	rng    *rand.Rand // main loop only
	status io.Writer

	logMu   sync.Mutex
	logFile *os.File

	evMu   sync.Mutex
	events []chaos.Event

	points chan pointHit

	brokerAddr string
	brokerPID  int
	sinkURL    string
	sinkPID    int

	// Main loop only.
	workers    map[int]bool // live worker PIDs → frozen?
	spawned    int
	covered    map[string]bool
	brokerDown int
}

type pointHit struct {
	pid, attempt int
	task         queue.TaskID
	point        string
	applied      bool
	seen         time.Time
}

func run(cfg config, status io.Writer) (*report, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.seed == 0 {
		cfg.seed = time.Now().UnixNano()
	}
	dir := filepath.Join(cfg.outDir, fmt.Sprintf("run-%s-%d", time.Now().UTC().Format("20060102-150405"), cfg.seed))
	if err := os.MkdirAll(cfg.outDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0o755); err != nil { // fails if it exists: never reuse old data
		return nil, err
	}
	logPath := filepath.Join(dir, "processes.log")
	lf, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	defer lf.Close()

	h := &harness{
		cfg: cfg, dir: dir, sup: chaos.NewSupervisor(), rng: rand.New(rand.NewSource(cfg.seed)), status: status,
		logFile: lf, points: make(chan pointHit, 1024),
		workers: map[int]bool{}, covered: map[string]bool{},
	}
	// Whatever happens, nothing we started outlives the harness.
	defer h.sup.KillAll()
	hl, err := os.Create(filepath.Join(dir, "harness.log"))
	if err != nil {
		return nil, err
	}
	defer hl.Close()
	h.status = io.MultiWriter(status, hl)
	h.statusf("seed %d: %d tasks (%d poison), %d workers x %d", cfg.seed, cfg.tasks, cfg.poison, cfg.workers, cfg.concurrency)

	start := time.Now()
	in, err := h.attack()
	if err != nil {
		return nil, err
	}
	if err := writeEvents(filepath.Join(dir, "events.jsonl"), in.Events); err != nil {
		return nil, err
	}
	r := chaos.Verify(in)
	rep := &report{OK: r.OK(), Seed: cfg.seed, Duration: time.Since(start).Round(time.Millisecond).String(),
		Counts: r.Counts, Violations: r.Violations, Logs: logPath}
	if rep.Violations == nil {
		rep.Violations = []string{}
	}
	b, _ := json.MarshalIndent(rep, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "report.json"), b, 0o644); err != nil {
		return rep, err
	}
	h.statusf("%d violations; counts %v", len(rep.Violations), rep.Counts)
	return rep, nil
}

func (h *harness) statusf(format string, args ...any) {
	fmt.Fprintf(h.status, time.Now().Format("15:04:05.000")+" "+format+"\n", args...)
}

func (h *harness) record(e chaos.Event) {
	if e.At.IsZero() {
		e.At = time.Now()
	}
	h.evMu.Lock()
	h.events = append(h.events, e)
	h.evMu.Unlock()
}

// attack runs the whole experiment and returns what the verifier needs.
func (h *harness) attack() (chaos.Input, error) {
	cfg := h.cfg
	var in chaos.Input

	// A fixed broker address, so it can be restarted where workers expect it.
	addr, err := freeAddr()
	if err != nil {
		return in, err
	}
	h.brokerAddr = addr
	if h.sinkPID, h.sinkURL, err = h.startServer("sink", "sink listening",
		"-addr", "127.0.0.1:0", "-data", filepath.Join(h.dir, "sink.log")); err != nil {
		return in, err
	}
	if err := h.startBroker(); err != nil {
		return in, err
	}
	brokerURL := "http://" + h.brokerAddr
	client := broker.NewClient(brokerURL, nil)
	defer client.Close()

	for i := 0; i < cfg.workers; i++ {
		if err := h.spawnWorker(); err != nil {
			return in, err
		}
	}

	// The producer enqueues under idempotency keys, retrying each until the
	// broker answers, while the broker may be killed underneath it.
	type produced struct {
		tasks   []chaos.Task
		retries int
		err     error
	}
	prodDone := make(chan produced, 1)
	prodRNG := rand.New(rand.NewSource(cfg.seed + 1))
	go func() {
		var p produced
		isPoison := map[int]bool{}
		for _, i := range prodRNG.Perm(cfg.tasks)[:cfg.poison] {
			isPoison[i] = true
		}
		gap := cfg.produceOver / time.Duration(cfg.tasks)
		deadline := time.Now().Add(cfg.timeout)
		for i := 0; i < cfg.tasks; i++ {
			key := fmt.Sprintf("job-%06d", i)
			spec := map[string]int{"work_ms": 5 + prodRNG.Intn(30)}
			if isPoison[i] {
				spec = map[string]int{"fail_attempts": 1 << 20}
			}
			payload, _ := json.Marshal(spec)
			for {
				id, _, err := client.EnqueueIdempotent(key, payload)
				if err == nil {
					p.tasks = append(p.tasks, chaos.Task{Key: key, ID: id, Poison: isPoison[i]})
					break
				}
				if time.Now().After(deadline) {
					p.err = fmt.Errorf("enqueue %s: %w", key, err)
					prodDone <- p
					return
				}
				p.retries++
				time.Sleep(20 * time.Millisecond)
			}
			time.Sleep(gap)
		}
		prodDone <- p
	}()

	// Attack until the producer is done and every task is done or dead.
	forced := []string{"kill", "freeze", "broker"} // cover each kind early
	if cfg.brokerKills == 0 {
		forced = forced[:2]
	}
	tick := time.NewTicker(cfg.interval)
	defer tick.Stop()
	thaw := make(chan int, 64)
	deadline := time.Now().Add(cfg.timeout)
	var prod *produced
	for {
		select {
		case p := <-prodDone:
			if p.err != nil {
				return in, p.err
			}
			prod = &p
			h.statusf("producer done: %d tasks, %d enqueue retries", len(p.tasks), p.retries)
			continue
		case hit := <-h.points:
			if err := h.onPoint(hit); err != nil {
				return in, err
			}
			continue
		case pid := <-thaw:
			if frozen, ok := h.workers[pid]; ok && frozen {
				if err := h.sup.Signal(pid, syscall.SIGCONT); err != nil {
					return in, err
				}
				h.workers[pid] = false
			}
			continue
		case <-tick.C:
		}

		if time.Now().After(deadline) {
			st, _ := client.Stats()
			return in, fmt.Errorf("timed out after %v: %+v", cfg.timeout, st)
		}
		if prod != nil {
			if st, err := client.Stats(); err == nil && st.Done+st.Dead >= len(prod.tasks) &&
				st.Pending == 0 && st.Delayed == 0 && st.InFlight == 0 {
				break
			}
		}
		action := ""
		if len(forced) > 0 {
			action, forced = forced[0], forced[1:]
		} else {
			switch x := h.rng.Float64(); {
			case x < 0.25 && h.brokerDown < cfg.brokerKills:
				action = "broker"
			case x < 0.5:
				action = "freeze"
			default:
				action = "kill"
			}
		}
		if err := h.randomAttack(action, thaw); err != nil {
			return in, err
		}
	}

	// Wind down: wake frozen workers (any stale attempt they hold plays out
	// as a zombie), stop everyone cleanly, then read the final state.
	for pid, frozen := range h.workers {
		if frozen {
			if err := h.sup.Signal(pid, syscall.SIGCONT); err != nil {
				return in, err
			}
		}
	}
	for pid := range h.workers {
		if err := h.sup.Terminate(pid, 15*time.Second); err != nil {
			return in, err
		}
	}
	h.workers = map[int]bool{}

	if in.Stats, err = client.Stats(); err != nil {
		return in, err
	}
	if in.Dead, err = client.Dead(); err != nil {
		return in, err
	}
	sc := sink.NewClient(h.sinkURL, nil)
	defer sc.Close()
	ctx := context.Background()
	if in.Effects, err = sc.Effects(ctx); err != nil {
		return in, err
	}
	sst, err := sc.Stats(ctx)
	if err != nil {
		return in, err
	}
	in.SinkDuplicates = sst.Duplicates
	if err := h.sup.Terminate(h.brokerPID, 15*time.Second); err != nil {
		return in, err
	}
	if err := h.sup.Terminate(h.sinkPID, 15*time.Second); err != nil {
		return in, err
	}

	in.Tasks = prod.tasks
	in.MaxAttempts = cfg.maxAttempts
	h.evMu.Lock()
	in.Events = append([]chaos.Event(nil), h.events...)
	h.evMu.Unlock()
	in.RequirePoints = []string{chaos.PointAfterClaim, chaos.PointAfterEffect, chaos.PointAfterAck}
	in.RequireKinds = []chaos.EventKind{chaos.KillRandom, chaos.Freeze, chaos.Absorbed}
	if cfg.brokerKills > 0 {
		in.RequireKinds = append(in.RequireKinds, chaos.BrokerKill)
	}
	return in, nil
}

// onPoint decides whether to kill a worker that just reported stalling at a
// crash point.
func (h *harness) onPoint(hit pointHit) error {
	frozen, live := h.workers[hit.pid]
	if !live || frozen {
		return nil
	}
	if time.Since(hit.seen) > h.cfg.stall/2 {
		return nil // too late to be sure it is still stalled there
	}
	point := hit.point
	if point == chaos.PointAfterEffect && !hit.applied {
		point += "_absorbed" // covered separately: only an applied effect is W2
	}
	if h.covered[point] && h.rng.Float64() >= h.cfg.killProb {
		return nil
	}
	if err := h.sup.Kill(hit.pid); err != nil {
		if errors.Is(err, chaos.ErrExited) {
			return nil
		}
		return err
	}
	delete(h.workers, hit.pid)
	h.covered[point] = true
	h.record(chaos.Event{Kind: chaos.KillAtPoint, PID: hit.pid, Task: hit.task, Attempt: hit.attempt,
		Point: hit.point, Applied: hit.applied})
	h.statusf("SIGKILL worker %d at %s (task %s attempt %d, applied %v)", hit.pid, hit.point, hit.task, hit.attempt, hit.applied)
	return h.spawnWorker()
}

func (h *harness) randomAttack(action string, thaw chan<- int) error {
	var running []int
	for pid, frozen := range h.workers {
		if !frozen {
			running = append(running, pid)
		}
	}
	sort.Ints(running) // map order is random; keep runs reproducible
	switch action {
	case "broker":
		h.brokerDown++
		old := h.brokerPID
		if err := h.sup.Kill(old); err != nil {
			return err
		}
		h.record(chaos.Event{Kind: chaos.BrokerKill, PID: old})
		h.statusf("SIGKILL broker %d; restarting", old)
		return h.startBroker()
	case "freeze":
		if len(running) < 2 || len(running) < len(h.workers) {
			return nil // keep someone working; one frozen at a time
		}
		pid := running[h.rng.Intn(len(running))]
		if err := h.sup.Signal(pid, syscall.SIGSTOP); err != nil {
			return err
		}
		h.workers[pid] = true
		h.record(chaos.Event{Kind: chaos.Freeze, PID: pid})
		h.statusf("SIGSTOP worker %d for %v", pid, h.cfg.freeze)
		time.AfterFunc(h.cfg.freeze, func() { thaw <- pid })
	case "kill":
		if len(running) == 0 {
			return nil
		}
		pid := running[h.rng.Intn(len(running))]
		if err := h.sup.Kill(pid); err != nil {
			return err
		}
		delete(h.workers, pid)
		h.record(chaos.Event{Kind: chaos.KillRandom, PID: pid})
		h.statusf("SIGKILL worker %d at a random moment", pid)
		return h.spawnWorker()
	}
	return nil
}

func (h *harness) spawnWorker() error {
	h.spawned++
	cmd := exec.Command(filepath.Join(h.cfg.binDir, "worker"),
		"-broker", "http://"+h.brokerAddr, "-sink", h.sinkURL,
		"-concurrency", fmt.Sprint(h.cfg.concurrency), "-poll", "10ms",
		"-chaos-prob", fmt.Sprint(h.cfg.chaosProb), "-chaos-stall", h.cfg.stall.String(),
		"-chaos-seed", fmt.Sprint(h.cfg.seed+int64(h.spawned)*7919))
	var pidv atomic.Int64 // read by the log goroutine, which may start first
	cmd.Stderr = &lineWriter{fn: func(line []byte) {
		h.logLine("worker", int(pidv.Load()), line)
		h.onWorkerLine(line)
	}}
	pid, err := h.sup.Start("worker", cmd)
	if err != nil {
		return err
	}
	pidv.Store(int64(pid))
	h.workers[pid] = false
	return nil
}

// onWorkerLine turns worker log lines into events. It runs on the goroutine
// copying that worker's stderr, so it must never block on the main loop.
func (h *harness) onWorkerLine(line []byte) {
	var l struct {
		Msg      string
		PID      int
		Task     queue.TaskID
		Attempt  int
		Point    string
		Applied  bool
		Original string
	}
	if json.Unmarshal(line, &l) != nil {
		return
	}
	switch l.Msg {
	case "chaos point":
		select {
		case h.points <- pointHit{pid: l.PID, task: l.Task, attempt: l.Attempt, point: l.Point, applied: l.Applied, seen: time.Now()}:
		default: // the main loop is far behind; skip this one
		}
	case "effect already applied; acking":
		var oa, op int
		fmt.Sscanf(l.Original, "%d %d", &oa, &op)
		h.record(chaos.Event{Kind: chaos.Absorbed, PID: l.PID, Task: l.Task, Attempt: l.Attempt, OrigPID: op, OrigAttempt: oa})
	case "task failed, will retry", "lease lost; result discarded", "ack failed; task may be redelivered":
		h.record(chaos.Event{Kind: chaos.Unacked, PID: l.PID, Task: l.Task, Attempt: l.Attempt})
	}
}

func (h *harness) startBroker() error {
	args := []string{"-addr", h.brokerAddr, "-data", filepath.Join(h.dir, "queue.log"),
		"-visibility", h.cfg.visibility.String(), "-reap-interval", "100ms",
		"-max-attempts", fmt.Sprint(h.cfg.maxAttempts), "-backoff-base", "50ms", "-backoff-max", "1s",
		"-backoff-jitter", "0.5"}
	var err error
	for try := 0; try < 20; try++ { // the old socket may linger briefly
		if h.brokerPID, _, err = h.startServer("broker", "broker listening", args...); err == nil {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return err
}

// startServer runs a server binary and waits for its listening log line,
// which carries the bound address.
func (h *harness) startServer(name, listening string, args ...string) (int, string, error) {
	addrC := make(chan string, 1)
	cmd := exec.Command(filepath.Join(h.cfg.binDir, name), args...)
	var pidv atomic.Int64
	cmd.Stderr = &lineWriter{fn: func(line []byte) {
		h.logLine(name, int(pidv.Load()), line)
		var l struct{ Msg, Addr string }
		if json.Unmarshal(line, &l) == nil && l.Msg == listening {
			select {
			case addrC <- l.Addr:
			default:
			}
		}
	}}
	pid, err := h.sup.Start(name, cmd)
	if err != nil {
		return 0, "", err
	}
	pidv.Store(int64(pid))
	exited, _ := h.sup.Exited(pid)
	select {
	case addr := <-addrC:
		return pid, "http://" + addr, nil
	case <-exited:
		h.sup.Kill(pid) // forget it
		return 0, "", fmt.Errorf("%s exited at startup (see logs)", name)
	case <-time.After(15 * time.Second):
		h.sup.Kill(pid)
		return 0, "", fmt.Errorf("%s did not start listening", name)
	}
}

func (h *harness) logLine(name string, pid int, line []byte) {
	h.logMu.Lock()
	defer h.logMu.Unlock()
	fmt.Fprintf(h.logFile, "%s %d %s\n", name, pid, line)
}

func freeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

// lineWriter calls fn for each complete line written to it. exec runs it on
// one goroutine per process, and cmd.Wait returns only after the last line,
// so nothing a killed process wrote is lost.
type lineWriter struct {
	buf []byte
	fn  func([]byte)
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			return len(p), nil
		}
		w.fn(append([]byte(nil), w.buf[:i]...))
		w.buf = w.buf[i+1:]
	}
}

func writeEvents(path string, events []chaos.Event) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	for _, e := range events {
		if err := enc.Encode(e); err != nil {
			f.Close()
			return err
		}
	}
	return f.Close()
}
