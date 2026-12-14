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
//
// For the chaos harness, -chaos-prob turns on crash points: at after_claim,
// after_effect (the effect is applied, the ack not yet sent) and after_ack,
// the worker may log "chaos point" and stall for -chaos-stall. The harness
// reads that line and decides whether to SIGKILL this exact process while it
// is stalled. The worker never kills itself; the stall just holds it at a
// known point long enough for the harness to act.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"sync"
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
	chaosProb   float64
	chaosStall  time.Duration
	chaosSeed   int64
}

func main() {
	var cfg config
	flag.StringVar(&cfg.brokerURL, "broker", "http://localhost:8080", "broker base URL")
	flag.IntVar(&cfg.concurrency, "concurrency", 1, "tasks to run at once")
	flag.StringVar(&cfg.sinkURL, "sink", "http://localhost:8081", "effects sink base URL")
	flag.DurationVar(&cfg.poll, "poll", 100*time.Millisecond, "wait after finding the queue empty")
	flag.Float64Var(&cfg.chaosProb, "chaos-prob", 0, "chance of stalling at each crash point (0 disables; testing only)")
	flag.DurationVar(&cfg.chaosStall, "chaos-stall", time.Second, "how long to stall at a crash point")
	flag.Int64Var(&cfg.chaosSeed, "chaos-seed", 0, "seed for crash point choices (0 = time-based)")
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
	log.Info("worker started", "broker", cfg.brokerURL, "sink", cfg.sinkURL, "concurrency", cfg.concurrency,
		"chaos_prob", cfg.chaosProb)
	cp := newChaosPoints(cfg, log)
	err := worker.Run(ctx, worker.Config{
		Queue:        q,
		Handler:      demoHandler(effects, log, cp),
		Concurrency:  cfg.concurrency,
		PollInterval: cfg.poll,
		Log:          log,
		OnResult: func(r worker.Result) {
			if r.Outcome == worker.Acked {
				cp.at("after_ack", r.Task, true)
			}
		},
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

func demoHandler(effects *sink.Client, log *slog.Logger, cp *chaosPoints) worker.Handler {
	pid := os.Getpid()
	return func(ctx context.Context, t queue.Task) error {
		var spec demoTask
		_ = json.Unmarshal(t.Payload, &spec)
		cp.at("after_claim", t, false)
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
		// The window between the side effect and the ack (W2).
		cp.at("after_effect", t, res.Applied)
		return nil
	}
}

// chaosPoints stalls the worker at named points, at random, so the chaos
// harness can kill it there. A nil *chaosPoints never stalls.
type chaosPoints struct {
	prob  float64
	stall time.Duration
	log   *slog.Logger
	mu    sync.Mutex
	rng   *rand.Rand
}

func newChaosPoints(cfg config, log *slog.Logger) *chaosPoints {
	if cfg.chaosProb <= 0 {
		return nil
	}
	seed := cfg.chaosSeed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	return &chaosPoints{prob: cfg.chaosProb, stall: cfg.chaosStall, log: log, rng: rand.New(rand.NewSource(seed))}
}

// at maybe stalls at point for task t. applied says whether this attempt
// applied the side effect itself (rather than finding it already applied).
func (c *chaosPoints) at(point string, t queue.Task, applied bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	hit := c.rng.Float64() < c.prob
	c.mu.Unlock()
	if !hit {
		return
	}
	// slog writes the line to stderr before returning, so the harness can
	// see it while we stall.
	c.log.Info("chaos point", "point", point, "task", t.ID, "attempt", t.Attempts, "applied", applied,
		"stall", c.stall)
	time.Sleep(c.stall)
}
