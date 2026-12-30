// Command bench measures throughput and end-to-end latency of the real
// system (broker, sink and worker processes) at several worker counts.
//
// For each worker count it starts a fresh broker and sink, then:
//
//  1. Throughput: enqueues a backlog of empty tasks, starts the workers (one
//     task at a time each), and measures how fast side effects land in the
//     sink, from the first effect to the last.
//  2. Latency: enqueues tasks open-loop at a fixed rate, a fraction of the
//     measured throughput, and measures each task's time from its scheduled
//     enqueue to its side effect in the sink. Timing from the schedule, not
//     the actual send, keeps a slow enqueue from hiding delay (coordinated
//     omission).
//
// Every task is fully durable: the broker fsyncs its enqueue, claim and ack
// records and the sink fsyncs the effect before answering. Requests that
// arrive together share an fsync (group commit). Processes are started and stopped through
// chaos.Supervisor, by exact PID. Run it under Docker Compose (see
// compose.yaml) for a contained, repeatable environment.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"dtq/broker"
	"dtq/chaos"
	"dtq/queue"
	"dtq/sink"
)

type config struct {
	binDir       string
	outDir       string
	dataDir      string // queue and sink logs; "" = inside the run directory
	workers      []int
	tasks        int     // backlog for the throughput phase
	latencyTasks int     // tasks in the latency phase
	load         float64 // latency phase rate, as a fraction of measured throughput
	workMS       int     // simulated work per task
	poll         time.Duration
}

// result is one row of the benchmark.
type result struct {
	Workers        int     `json:"workers"`
	Throughput     float64 `json:"throughput_per_sec"`
	LatencyRate    float64 `json:"latency_rate_per_sec"`
	P50            float64 `json:"p50_ms"`
	P99            float64 `json:"p99_ms"`
	Max            float64 `json:"max_ms"`
	ThroughputN    int     `json:"throughput_tasks"`
	LatencySamples int     `json:"latency_tasks"`
}

func main() {
	var cfg config
	var workers string
	flag.StringVar(&cfg.binDir, "bin", ".", "directory holding the broker, sink and worker binaries")
	flag.StringVar(&cfg.outDir, "out", "bench-out", "each run writes data, logs and results to a new run-* directory here")
	flag.StringVar(&cfg.dataDir, "data", "", "where the queue and sink logs go (default: the run directory); deleted after each step")
	flag.StringVar(&workers, "workers", "1,4,16", "comma-separated worker process counts")
	flag.IntVar(&cfg.tasks, "tasks", 3000, "backlog size for the throughput phase")
	flag.IntVar(&cfg.latencyTasks, "latency-tasks", 2000, "tasks in the latency phase")
	flag.Float64Var(&cfg.load, "load", 0.5, "latency phase rate as a fraction of measured throughput")
	flag.IntVar(&cfg.workMS, "work-ms", 0, "simulated work per task, in milliseconds")
	flag.DurationVar(&cfg.poll, "poll", 2*time.Millisecond, "workers' wait after finding the queue empty")
	flag.Parse()
	var err error
	if cfg.workers, err = parseInts(workers); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(2)
	}
	results, err := run(cfg, os.Stderr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
	fmt.Print(table(results))
}

func parseInts(s string) ([]int, error) {
	var out []int
	for _, f := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(f))
		if err != nil || n < 1 {
			return nil, fmt.Errorf("bad worker count %q", f)
		}
		out = append(out, n)
	}
	return out, nil
}

func run(cfg config, status io.Writer) ([]result, error) {
	if cfg.tasks < 2 || cfg.latencyTasks < 1 || cfg.load <= 0 || len(cfg.workers) == 0 {
		return nil, errors.New("need tasks >= 2, latency-tasks >= 1, load > 0 and at least one worker count")
	}
	runName := "run-" + time.Now().UTC().Format("20060102-150405")
	dir := filepath.Join(cfg.outDir, runName)
	dataRoot := dir
	if cfg.dataDir != "" {
		dataRoot = filepath.Join(cfg.dataDir, runName)
	}
	if err := os.MkdirAll(cfg.outDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, err
	}
	logf, err := os.Create(filepath.Join(dir, "processes.log"))
	if err != nil {
		return nil, err
	}
	defer logf.Close()
	var logMu sync.Mutex
	logLine := func(name string) func(int, []byte) {
		return func(pid int, line []byte) {
			logMu.Lock()
			fmt.Fprintf(logf, "%s %d %s\n", name, pid, line)
			logMu.Unlock()
		}
	}

	var results []result
	for _, w := range cfg.workers {
		data := filepath.Join(dataRoot, fmt.Sprintf("workers-%d", w))
		r, err := runOne(cfg, w, data, logLine, status)
		if err != nil {
			return results, fmt.Errorf("%d workers: %w", w, err)
		}
		if err := os.RemoveAll(data); err != nil { // keep the disk from filling across runs
			return results, err
		}
		results = append(results, r)
		fmt.Fprintf(status, "%2d workers: %.0f tasks/s; at %.0f/s p50 %.1fms p99 %.1fms\n",
			w, r.Throughput, r.LatencyRate, r.P50, r.P99)
	}
	b, _ := json.MarshalIndent(results, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "results.json"), b, 0o644); err != nil {
		return results, err
	}
	return results, os.WriteFile(filepath.Join(dir, "results.md"), []byte(table(results)), 0o644)
}

func runOne(cfg config, workers int, dir string, logLine func(string) func(int, []byte), status io.Writer) (result, error) {
	r := result{Workers: workers}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return r, err
	}
	sup := chaos.NewSupervisor()
	defer sup.KillAll()
	bin := func(name string, args ...string) *exec.Cmd {
		return exec.Command(filepath.Join(cfg.binDir, name), args...)
	}
	sinkPID, sinkURL, err := sup.StartServer("sink", bin("sink", "-addr", "127.0.0.1:0",
		"-data", filepath.Join(dir, "sink.log")), "sink listening", logLine("sink"))
	if err != nil {
		return r, err
	}
	brokerPID, brokerURL, err := sup.StartServer("broker", bin("broker", "-addr", "127.0.0.1:0",
		"-data", filepath.Join(dir, "queue.log"), "-compact-interval", "0"), "broker listening", logLine("broker"))
	if err != nil {
		return r, err
	}
	client := broker.NewClient(brokerURL, nil)
	defer client.Close()
	sc := sink.NewClient(sinkURL, nil)
	defer sc.Close()
	payload, _ := json.Marshal(map[string]int{"work_ms": cfg.workMS})

	// 1. Throughput: a backlog, then the workers.
	if err := enqueueAll(client, cfg.tasks, payload); err != nil {
		return r, err
	}
	var pids []int
	for i := 0; i < workers; i++ {
		pid, err := sup.StartLogged("worker", bin("worker", "-broker", brokerURL, "-sink", sinkURL,
			"-concurrency", "1", "-poll", cfg.poll.String()), logLine("worker"))
		if err != nil {
			return r, err
		}
		pids = append(pids, pid)
	}
	if err := waitDone(client, cfg.tasks); err != nil {
		return r, err
	}
	effects, err := sc.Effects(context.Background())
	if err != nil {
		return r, err
	}
	if len(effects) != cfg.tasks {
		return r, fmt.Errorf("%d effects after the throughput phase, want %d", len(effects), cfg.tasks)
	}
	first, last := effects[0].At, effects[0].At
	for _, e := range effects {
		if e.At.Before(first) {
			first = e.At
		}
		if e.At.After(last) {
			last = e.At
		}
	}
	r.ThroughputN = cfg.tasks
	r.Throughput = float64(cfg.tasks-1) / last.Sub(first).Seconds()
	seen := len(effects)

	// 2. Latency: open-loop arrivals at a fraction of that throughput.
	r.LatencyRate = cfg.load * r.Throughput
	gap := time.Duration(float64(time.Second) / r.LatencyRate)
	scheduled := make(map[queue.TaskID]time.Time, cfg.latencyTasks)
	var mu sync.Mutex
	var wg sync.WaitGroup
	errc := make(chan error, 1)
	start := time.Now().Add(50 * time.Millisecond)
	for i := 0; i < cfg.latencyTasks; i++ {
		at := start.Add(time.Duration(i) * gap)
		time.Sleep(time.Until(at))
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := client.Enqueue(payload)
			if err != nil {
				select {
				case errc <- err:
				default:
				}
				return
			}
			mu.Lock()
			scheduled[id] = at
			mu.Unlock()
		}()
	}
	wg.Wait()
	select {
	case err := <-errc:
		return r, fmt.Errorf("enqueue: %w", err)
	default:
	}
	if err := waitDone(client, cfg.tasks+cfg.latencyTasks); err != nil {
		return r, err
	}
	if effects, err = sc.Effects(context.Background()); err != nil {
		return r, err
	}
	var lat []float64
	for _, e := range effects[seen:] {
		at, ok := scheduled[queue.TaskID(e.Key)]
		if !ok {
			return r, fmt.Errorf("effect for unexpected task %s", e.Key)
		}
		lat = append(lat, float64(e.At.Sub(at))/float64(time.Millisecond))
	}
	if len(lat) != cfg.latencyTasks {
		return r, fmt.Errorf("%d latency samples, want %d", len(lat), cfg.latencyTasks)
	}
	sort.Float64s(lat)
	r.LatencySamples = len(lat)
	r.P50, r.P99, r.Max = percentile(lat, 0.50), percentile(lat, 0.99), lat[len(lat)-1]

	for _, pid := range append(pids, brokerPID, sinkPID) {
		if err := sup.Terminate(pid, 10*time.Second); err != nil {
			return r, err
		}
	}
	return r, nil
}

// enqueueAll enqueues n tasks from a few concurrent producers.
func enqueueAll(c *broker.Client, n int, payload []byte) error {
	const producers = 16
	var wg sync.WaitGroup
	errc := make(chan error, producers)
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := p; i < n; i += producers {
				if _, err := c.Enqueue(payload); err != nil {
					errc <- err
					return
				}
			}
		}(p)
	}
	wg.Wait()
	close(errc)
	return <-errc // nil if none
}

func waitDone(c *broker.Client, done int) error {
	deadline := time.Now().Add(5 * time.Minute)
	for {
		st, err := c.Stats()
		if err != nil {
			return err
		}
		if st.Done == done {
			return nil
		}
		if st.Dead > 0 {
			return fmt.Errorf("%d tasks dead-lettered", st.Dead)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out: %+v", st)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// percentile returns the nearest-rank p-th percentile of sorted samples.
func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return math.NaN()
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	return sorted[max(0, min(i, len(sorted)-1))]
}

func table(rs []result) string {
	var b strings.Builder
	b.WriteString("| workers | throughput (tasks/s) | latency at (tasks/s) | p50 (ms) | p99 (ms) | max (ms) |\n")
	b.WriteString("|--:|--:|--:|--:|--:|--:|\n")
	for _, r := range rs {
		fmt.Fprintf(&b, "| %d | %.0f | %.0f | %.1f | %.1f | %.1f |\n",
			r.Workers, r.Throughput, r.LatencyRate, r.P50, r.P99, r.Max)
	}
	return b.String()
}
