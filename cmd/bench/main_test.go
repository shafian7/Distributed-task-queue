package main

import (
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	s := make([]float64, 100)
	for i := range s {
		s[i] = float64(i + 1) // 1..100
	}
	for _, c := range []struct{ p, want float64 }{{0.5, 50}, {0.99, 99}, {1, 100}, {0, 1}} {
		if got := percentile(s, c.p); got != c.want {
			t.Errorf("percentile(%v) = %v, want %v", c.p, got, c.want)
		}
	}
	if got := percentile([]float64{7}, 0.99); got != 7 {
		t.Errorf("single sample: %v", got)
	}
}

func TestParseInts(t *testing.T) {
	if got, err := parseInts("1, 4,16"); err != nil || len(got) != 3 || got[2] != 16 {
		t.Fatalf("parseInts = %v, %v", got, err)
	}
	for _, bad := range []string{"", "0", "1,x"} {
		if _, err := parseInts(bad); err == nil {
			t.Errorf("parseInts(%q) accepted", bad)
		}
	}
}

// A tiny run end to end: real processes, sane numbers, files written.
func TestBenchRun(t *testing.T) {
	if testing.Short() {
		t.Skip("multi-process benchmark")
	}
	_, thisFile, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(thisFile), "..", "..")
	binDir := t.TempDir()
	for _, name := range []string{"broker", "sink", "worker"} {
		cmd := exec.Command("go", "build", "-o", filepath.Join(binDir, name), "./cmd/"+name)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s: %v\n%s", name, err, out)
		}
	}
	out := t.TempDir()
	var status strings.Builder
	rs, err := run(config{binDir: binDir, outDir: out, workers: []int{1, 2}, tasks: 40, latencyTasks: 30,
		load: 0.5, poll: 2 * time.Millisecond}, &status)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, status.String())
	}
	if len(rs) != 2 {
		t.Fatalf("%d results", len(rs))
	}
	for _, r := range rs {
		if r.Throughput <= 0 || r.LatencySamples != 30 || r.P50 <= 0 || r.P50 > r.P99 || r.P99 > r.Max {
			t.Errorf("implausible result %+v", r)
		}
	}
	files, _ := filepath.Glob(filepath.Join(out, "run-*", "results.md"))
	if len(files) != 1 {
		t.Fatalf("results.md files: %v", files)
	}
	t.Logf("\n%s", table(rs))
}
