// Command sink serves an idempotent effects store over HTTP. Workers apply
// each task's side effect here keyed by the task's ID, so a task redelivered
// after a crash cannot apply its effect twice. The chaos verifier reads it.
package main

import (
	"context"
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

	"dtq/sink"
)

type config struct {
	addr     string
	dataPath string
}

func main() {
	var cfg config
	flag.StringVar(&cfg.addr, "addr", ":8081", "listen address")
	flag.StringVar(&cfg.dataPath, "data", "data/sink.log", "path of the effects log")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log, nil); err != nil {
		log.Error("sink failed", "err", err)
		os.Exit(1)
	}
}

// run serves until ctx is cancelled. ready, if not nil, receives the actual
// listen address once the sink accepts requests.
func run(ctx context.Context, cfg config, log *slog.Logger, ready func(addr string)) error {
	if err := os.MkdirAll(filepath.Dir(cfg.dataPath), 0o755); err != nil {
		return err
	}
	st, err := sink.Open(cfg.dataPath)
	if err != nil {
		return err
	}
	defer st.Close()
	rec := st.Recovery()
	stats, _ := st.Stats()
	log.Info("sink opened", "path", cfg.dataPath, "records", rec.Records,
		"truncated_bytes", rec.TruncatedBytes, "keys", stats.Keys)

	ln, err := net.Listen("tcp", cfg.addr)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           sink.NewServer(st, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("sink listening", "addr", ln.Addr().String())
	if ready != nil {
		ready(ln.Addr().String())
	}

	select {
	case <-ctx.Done():
		log.Info("shutting down")
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			return fmt.Errorf("http shutdown: %w", err)
		}
		return nil
	case err := <-serveErr:
		return fmt.Errorf("http server: %w", err)
	}
}
