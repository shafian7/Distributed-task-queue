// Command worker pulls tasks from a broker and runs a demo handler on them.
//
// The demo handler is what the multi-process and chaos tests drive. A task's
// payload is JSON:
//
//	{"work_ms": 50, "fail_attempts": 0}
//
// It "works" for work_ms, fails its first fail_attempts attempts, and on
// success records a side effect: one line "task_id attempt pid" appended to
// the effects file. Counting lines per task shows how often a task's side
// effect actually happened, which is what exactly-once is about.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"dtq/broker"
	"dtq/queue"
	"dtq/worker"
)

type config struct {
	brokerURL   string
	concurrency int
	effectsPath string
	poll        time.Duration
}

func main() {
	var cfg config
	flag.StringVar(&cfg.brokerURL, "broker", "http://localhost:8080", "broker base URL")
	flag.IntVar(&cfg.concurrency, "concurrency", 1, "tasks to run at once")
	flag.StringVar(&cfg.effectsPath, "effects", "data/effects.log", "file the demo handler appends side effects to")
	flag.DurationVar(&cfg.poll, "poll", 100*time.Millisecond, "wait after finding the queue empty")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("pid", os.Getpid())
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log); err != nil {
		log.Error("worker failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config, log *slog.Logger) error {
	effects, err := openEffects(cfg.effectsPath)
	if err != nil {
		return err
	}
	defer effects.Close()

	q := broker.NewClient(cfg.brokerURL, nil)
	defer q.Close()
	log.Info("worker started", "broker", cfg.brokerURL, "concurrency", cfg.concurrency)
	err = worker.Run(ctx, worker.Config{
		Queue:        q,
		Handler:      demoHandler(effects),
		Concurrency:  cfg.concurrency,
		PollInterval: cfg.poll,
		Log:          log,
	})
	log.Info("worker stopped")
	return err
}

// demoTask is the payload the demo handler understands. Unknown or non-JSON
// payloads are treated as zero work.
type demoTask struct {
	WorkMS       int `json:"work_ms"`
	FailAttempts int `json:"fail_attempts"`
}

func demoHandler(effects *effectsLog) worker.Handler {
	return func(ctx context.Context, t queue.Task) error {
		var spec demoTask
		_ = json.Unmarshal(t.Payload, &spec)
		select {
		case <-time.After(time.Duration(spec.WorkMS) * time.Millisecond):
		case <-ctx.Done():
			return context.Cause(ctx)
		}
		if t.Attempts <= spec.FailAttempts {
			return fmt.Errorf("demo: failing attempt %d of %d", t.Attempts, spec.FailAttempts)
		}
		// The side effect. Between this line and the ack lies the hard window:
		// a crash here means the effect happened but the queue never heard.
		return effects.record(t.ID, t.Attempts)
	}
}

// effectsLog appends one line per side effect. Each line is a single write on
// an O_APPEND file, so lines from concurrent workers (even in different
// processes on the same host) never interleave.
type effectsLog struct {
	mu sync.Mutex
	f  *os.File
}

func openEffects(path string) (*effectsLog, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &effectsLog{f: f}, nil
}

func (e *effectsLog) record(id queue.TaskID, attempt int) error {
	line := fmt.Sprintf("%s %d %d\n", id, attempt, os.Getpid())
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, err := e.f.WriteString(line); err != nil {
		return err
	}
	return e.f.Sync()
}

func (e *effectsLog) Close() error { return e.f.Close() }
