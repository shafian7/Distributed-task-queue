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
}

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", ":8080", "listen address")
	flag.StringVar(&cfg.dataPath, "data", "data/queue.log", "path of the queue's write-ahead log")
	flag.DurationVar(&cfg.visibility, "visibility", queue.DefaultVisibilityTimeout, "lease length for each claim")
	flag.DurationVar(&cfg.reapInterval, "reap-interval", time.Second, "how often to return expired leases to the queue")
	flag.DurationVar(&cfg.compactInterval, "compact-interval", time.Minute, "how often to consider compacting the log (0 disables)")
	flag.Int64Var(&cfg.compactMinBytes, "compact-min-bytes", 1<<20, "only compact once the log is at least this big")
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
	if err := os.MkdirAll(filepath.Dir(cfg.dataPath), 0o755); err != nil {
		return err
	}
	q, err := queue.OpenDisk(cfg.dataPath, queue.WithVisibilityTimeout(cfg.visibility))
	if err != nil {
		return err
	}
	defer q.Close()
	rec := q.Recovery()
	st, _ := q.Stats()
	log.Info("queue opened", "path", cfg.dataPath, "records", rec.Records, "truncated_bytes", rec.TruncatedBytes,
		"pending", st.Pending, "in_flight", st.InFlight, "done", st.Done)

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
	log.Info("broker listening", "addr", ln.Addr().String(), "visibility", cfg.visibility)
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
				log.Info("expired leases returned to queue", "count", n)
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
