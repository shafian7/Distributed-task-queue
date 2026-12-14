// Command broker serves a disk-backed task queue over HTTP. It is the only
// process that touches the queue's log; workers connect to it as clients.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"dtq/broker"
	"dtq/queue"
)

type config struct {
	addr            string
	dataPath        string
	visibility      time.Duration
	reapInterval    time.Duration
	compactInterval time.Duration
	compactMinBytes int64
	retry           queue.RetryPolicy
}

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", ":8080", "listen address")
	flag.StringVar(&cfg.dataPath, "data", "data/queue.log", "path of the queue's write-ahead log")
	flag.DurationVar(&cfg.visibility, "visibility", queue.DefaultVisibilityTimeout, "lease length for each claim")
	flag.DurationVar(&cfg.reapInterval, "reap-interval", time.Second, "how often to return expired leases to the queue")
	flag.DurationVar(&cfg.compactInterval, "compact-interval", time.Minute, "how often to consider compacting the log (0 disables)")
	flag.Int64Var(&cfg.compactMinBytes, "compact-min-bytes", 1<<20, "only compact once the log is at least this big")
	flag.IntVar(&cfg.retry.MaxAttempts, "max-attempts", 5, "claims a task gets before it is dead-lettered (0 = no limit)")
	flag.DurationVar(&cfg.retry.BaseDelay, "backoff-base", time.Second, "wait after a task's first failed attempt; doubles each attempt (0 = retry at once)")
	flag.DurationVar(&cfg.retry.MaxDelay, "backoff-max", time.Minute, "cap on the retry wait (0 = no cap)")
	flag.Float64Var(&cfg.retry.Jitter, "backoff-jitter", 0.5, "randomize each wait down by up to this fraction, in [0, 1]")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log, nil); err != nil {
		log.Error("broker failed", "err", err)
		os.Exit(1)
	}
}

// run serves until ctx is cancelled, then shuts down cleanly. ready, if not
// nil, receives the actual listen address once the broker accepts requests.
func run(ctx context.Context, cfg config, log *slog.Logger, ready func(addr string)) error {
	if err := cfg.retry.Validate(); err != nil {
		return err // checked here so a bad flag is an error, not a panic
	}
	if err := os.MkdirAll(filepath.Dir(cfg.dataPath), 0o755); err != nil {
		return err
	}
	q, err := queue.OpenDisk(cfg.dataPath, queue.WithVisibilityTimeout(cfg.visibility), queue.WithRetryPolicy(cfg.retry))
	if err != nil {
		return err
	}
	defer q.Close()
	rec := q.Recovery()
	st, _ := q.Stats()
	log.Info("queue opened", "path", cfg.dataPath, "records", rec.Records, "truncated_bytes", rec.TruncatedBytes,
		"pending", st.Pending, "delayed", st.Delayed, "in_flight", st.InFlight, "done", st.Done, "dead", st.Dead)

	ln, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           broker.NewServer(q, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("broker listening", "addr", ln.Addr().String(), "visibility", cfg.visibility,
		"max_attempts", cfg.retry.MaxAttempts, "backoff_base", cfg.retry.BaseDelay,
		"backoff_max", cfg.retry.MaxDelay, "backoff_jitter", cfg.retry.Jitter)
	if ready != nil {
		ready(ln.Addr().String())
	}

	housekeeping := time.NewTicker(cfg.reapInterval)
	defer housekeeping.Stop()
	var compactC <-chan time.Time
	if cfg.compactInterval > 0 {
		t := time.NewTicker(cfg.compactInterval)
		defer t.Stop()
		compactC = t.C
	}

	for {
		select {
		case <-ctx.Done():
			log.Info("shutting down")
			shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := srv.Shutdown(shutCtx); err != nil {
				return fmt.Errorf("http shutdown: %w", err)
			}
			return nil // deferred q.Close releases the log
		case err := <-serveErr:
			return fmt.Errorf("http server: %w", err)
		case <-housekeeping.C:
			n, err := q.Reap()
			if err != nil {
				if errors.Is(err, queue.ErrClosed) {
					return err
				}
				log.Error("reap failed", "err", err)
				continue
			}
			if n > 0 {
				st, _ := q.Stats()
				log.Info("expired leases reaped", "count", n, "delayed", st.Delayed, "dead", st.Dead)
			}
		case <-compactC:
			before := q.LogSize()
			if before < cfg.compactMinBytes {
				continue
			}
			if err := q.Compact(); err != nil {
				log.Error("compaction failed", "err", err)
				continue
			}
			log.Info("log compacted", "bytes_before", before, "bytes_after", q.LogSize())
		}
	}
}
