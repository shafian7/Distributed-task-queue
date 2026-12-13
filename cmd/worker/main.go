// Command worker pulls tasks from a broker and runs a demo handler on them.
//
// The demo handler is what the multi-process and chaos tests drive. A task's
// payload is JSON:
//
//	{"work_ms": 50, "fail_attempts": 0}
//
// It "works" for work_ms, fails its first fail_attempts attempts, and on
// success performs its side effect: it applies "attempt pid" to the effects
// sink under the idempotency key = task ID. If a previous attempt already
// applied it (the worker died before acking), the sink says so and nothing
// happens twice; the task is simply acked.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dtq/broker"
	"dtq/queue"
	"dtq/sink"
	"dtq/worker"
)

type config struct {
	brokerURL   string
	concurrency int
	sinkURL     string
	poll        time.Duration
}

func main() {
	var cfg config
	flag.StringVar(&cfg.brokerURL, "broker", "http://localhost:8080", "broker base URL")
	flag.IntVar(&cfg.concurrency, "concurrency", 1, "tasks to run at once")
	flag.StringVar(&cfg.sinkURL, "sink", "http://localhost:8081", "effects sink base URL")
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
	effects := sink.NewClient(cfg.sinkURL, nil)
	defer effects.Close()

	q := broker.NewClient(cfg.brokerURL, nil)
	defer q.Close()
	log.Info("worker started", "broker", cfg.brokerURL, "sink", cfg.sinkURL, "concurrency", cfg.concurrency)
	err := worker.Run(ctx, worker.Config{
		Queue:        q,
		Handler:      demoHandler(effects, log),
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

func demoHandler(effects *sink.Client, log *slog.Logger) worker.Handler {
	pid := os.Getpid()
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
		// The side effect, keyed by task ID. Between this call and the ack
		// lies the hard window: a crash there means the effect happened but
		// the queue never heard, so the task comes back. The retry lands here
		// again, and the sink answers "already applied" instead of applying
		// twice. Any error (including an unknown outcome) is safe to retry.
		res, err := effects.Apply(ctx, string(t.ID), []byte(fmt.Sprintf("%d %d", t.Attempts, pid)))
		if err != nil {
			return err
		}
		if !res.Applied {
			log.Info("effect already applied; acking", "task", t.ID, "attempt", t.Attempts,
				"original", string(res.Effect.Value))
		}
		return nil
	}
}
