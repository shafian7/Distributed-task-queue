package main

import (
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func buildBinaries(t *testing.T) string {
	t.Helper()
	_, thisFile, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(thisFile), "..", "..")
	dir := t.TempDir()
	for _, name := range []string{"broker", "sink", "worker"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(dir, name), "./cmd/"+name)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", name, err, out)
		}
	}
	return dir
}

// A small but complete chaos run: every kind of attack happens at least
// once, and the verifier must find no violation.
func TestChaosRun(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-process chaos run")
	}
	var status strings.Builder
	rep, err := run(config{
		binDir:      buildBinaries(t),
		outDir:      t.TempDir(),
		tasks:       150,
		poison:      2,
		workers:     4,
		concurrency: 2,
		chaosProb:   0.08,
		stall:       400 * time.Millisecond,
		killProb:    0.5,
		interval:    300 * time.Millisecond,
		freeze:      2500 * time.Millisecond,
		brokerKills: 2,
		produceOver: 2 * time.Second,
		visibility:  time.Second,
		maxAttempts: 8,
		timeout:     2 * time.Minute,
	}, &status)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, status.String())
	}
	t.Logf("seed %d, %s: %v", rep.Seed, rep.Duration, rep.Counts)
	if !rep.OK {
		t.Fatalf("violations:\n%s\nstatus:\n%s", strings.Join(rep.Violations, "\n"), status.String())
	}
}

func TestConfigRejectsShortFreeze(t *testing.T) {
	_, err := run(config{tasks: 1, workers: 1, concurrency: 1, maxAttempts: 3,
		visibility: time.Second, freeze: time.Second}, &strings.Builder{})
	if err == nil || !strings.Contains(err.Error(), "-freeze") {
		t.Fatalf("err = %v", err)
	}
}
