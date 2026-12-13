package sink

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"dtq/internal/wal"
)

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func mustApply(t *testing.T, s *Store, key, value string) Result {
	t.Helper()
	r, err := s.Apply(key, []byte(value))
	if err != nil {
		t.Fatalf("Apply(%q): %v", key, err)
	}
	return r
}

func TestApplyOnce(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "sink.log"))
	first := mustApply(t, s, "task-1", "charged $5")
	if !first.Applied || string(first.Effect.Value) != "charged $5" || first.Effect.Seq != 1 {
		t.Fatalf("first Apply = %+v", first)
	}
	// A retry, even with a different value (a nondeterministic handler),
	// does not apply and gets the original back.
	again := mustApply(t, s, "task-1", "charged $6")
	if again.Applied {
		t.Fatal("repeat Apply was applied")
	}
	if string(again.Effect.Value) != "charged $5" || again.Effect.Seq != 1 || !again.Effect.At.Equal(first.Effect.At) {
		t.Fatalf("repeat returned %+v, want the original effect", again.Effect)
	}
	if r := mustApply(t, s, "task-2", "x"); !r.Applied || r.Effect.Seq != 2 {
		t.Fatalf("second key = %+v", r)
	}
	st, _ := s.Stats()
	if st != (Stats{Keys: 2, Duplicates: 1}) {
		t.Fatalf("Stats = %+v", st)
	}
}

// The core guarantee: many callers racing on one key, exactly one applies,
// and all of them see the same stored effect.
func TestConcurrentSameKeyAppliesOnce(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "sink.log"))
	const callers = 64
	for round := 0; round < 20; round++ {
		key := fmt.Sprintf("k%d", round)
		var wg sync.WaitGroup
		results := make([]Result, callers)
		errs := make([]error, callers)
		start := make(chan struct{})
		for i := 0; i < callers; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				results[i], errs[i] = s.Apply(key, []byte(strconv.Itoa(i)))
			}(i)
		}
		close(start)
		wg.Wait()
		applied, winner := 0, ""
		for i, r := range results {
			if errs[i] != nil {
				t.Fatal(errs[i])
			}
			if r.Applied {
				applied++
				winner = strconv.Itoa(i)
			}
		}
		if applied != 1 {
			t.Fatalf("round %d: %d callers applied, want exactly 1", round, applied)
		}
		for _, r := range results {
			if string(r.Effect.Value) != winner {
				t.Fatalf("round %d: caller saw %q, winner wrote %q", round, r.Effect.Value, winner)
			}
		}
	}
	st, _ := s.Stats()
	if st.Keys != 20 || st.Duplicates != 20*(callers-1) {
		t.Fatalf("Stats = %+v", st)
	}
}

func TestReopenKeepsEffects(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sink.log")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		mustApply(t, s, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%d", i))
	}
	before, _ := s.Effects()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	s = open(t, path)
	if s.Recovery().Records != 100 {
		t.Fatalf("Recovery = %+v", s.Recovery())
	}
	after, _ := s.Effects()
	if len(after) != len(before) {
		t.Fatalf("%d effects after reopen, want %d", len(after), len(before))
	}
	for i := range before {
		b, a := before[i], after[i]
		if a.Key != b.Key || !bytes.Equal(a.Value, b.Value) || a.Seq != b.Seq || !a.At.Equal(b.At) {
			t.Fatalf("effect %d changed across reopen: %+v -> %+v", i, b, a)
		}
	}
	// Keys applied before the restart still dedupe after it.
	if r := mustApply(t, s, "k042", "new"); r.Applied || string(r.Effect.Value) != "v42" {
		t.Fatalf("Apply after reopen = %+v", r)
	}
	if e, ok, _ := s.Get("k007"); !ok || string(e.Value) != "v7" {
		t.Fatalf("Get = %+v, %v", e, ok)
	}
	if _, ok, _ := s.Get("missing"); ok {
		t.Fatal("Get found a missing key")
	}
}

func TestValidation(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "sink.log"))
	if _, err := s.Apply("", nil); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("empty key: %v", err)
	}
	if _, err := s.Apply(string(make([]byte, MaxKey+1)), nil); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("long key: %v", err)
	}
	if _, err := s.Apply("k", make([]byte, MaxValue+1)); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("big value: %v", err)
	}
	// Boundaries are accepted, including an empty value.
	mustApply(t, s, string(bytes.Repeat([]byte("k"), MaxKey)), "")
	if _, err := s.Apply("big", make([]byte, MaxValue)); err != nil {
		t.Fatalf("max value: %v", err)
	}
}

func TestClosed(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "sink.log"))
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if _, err := s.Apply("k", nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Apply after Close: %v", err)
	}
	if err := s.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second Close: %v", err)
	}
}

func TestSecondOpenIsLocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sink.log")
	s := open(t, path)
	if _, err := Open(path); !errors.Is(err, ErrLocked) {
		t.Fatalf("second Open: %v", err)
	}
	s.Close()
	open(t, path) // released
}

func TestTornTailIsTruncated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sink.log")
	s, _ := Open(path)
	mustApply(t, s, "a", "1")
	mustApply(t, s, "b", "2")
	s.Close()
	fi, _ := os.Stat(path)
	// Cut into the last record, as a crash mid-append would.
	if err := os.Truncate(path, fi.Size()-1); err != nil {
		t.Fatal(err)
	}
	s = open(t, path)
	if s.Recovery().TruncatedBytes == 0 {
		t.Fatal("torn tail not reported")
	}
	if _, ok, _ := s.Get("b"); ok {
		t.Fatal("torn record survived")
	}
	// The torn record never returned "applied", so applying it now is correct.
	if r := mustApply(t, s, "b", "2"); !r.Applied {
		t.Fatal("re-apply after torn tail was not applied")
	}
}

// A log naming the same key twice cannot come from this package; refuse it
// rather than pick one.
func TestDuplicateKeyInLogIsCorrupt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sink.log")
	l, _, err := wal.Open(path, logFormat, func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"1", "2"} {
		if err := l.Append(encode(nil, &Effect{Key: "dup", Value: []byte(v), At: time.Now()})); err != nil {
			t.Fatal(err)
		}
	}
	l.Close()
	if _, err := Open(path); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open = %v, want ErrCorrupt", err)
	}
}

func TestCodecRejectsBadBodies(t *testing.T) {
	good := encode(nil, &Effect{Key: "key", Value: []byte("v"), At: time.Now()})
	if _, err := decode(good); err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{
		"short":       good[:fixedBody-1],
		"zero key":    append(append(append([]byte{}, good[:8]...), 0, 0), "v"...),
		"key too big": append(append([]byte{}, good[:8]...), 0xff, 0x00),
	} {
		if _, err := decode(b); err == nil {
			t.Errorf("%s: decoded", name)
		}
	}
}

// SIGKILL a child process while it applies effects, many times. Every key the
// child was told "applied" must be in the store afterwards with its value,
// and no key may be applied twice across the restarts.
func TestSIGKILLDurability(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes")
	}
	path := filepath.Join(t.TempDir(), "sink.log")
	acked := map[string]string{}
	next := 0
	for round := 0; round < 15; round++ {
		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperSinkChild$")
		cmd.Env = append(os.Environ(), "DTQ_SINK_CHILD="+path, "DTQ_SINK_START="+strconv.Itoa(next))
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		pid := cmd.Process.Pid
		killAfter := 20 + round*7
		sc := bufio.NewScanner(out)
		n := 0
		for sc.Scan() {
			var key, val string
			if _, err := fmt.Sscan(sc.Text(), &key, &val); err != nil {
				continue
			}
			acked[key] = val
			if n++; n == killAfter {
				// SIGKILL only the process we spawned, by its own handle.
				_ = cmd.Process.Kill()
				break
			}
		}
		_ = cmd.Wait()
		if n < killAfter {
			t.Fatalf("round %d: child %d exited after %d applies", round, pid, n)
		}
		next += 10_000
	}

	s := open(t, path)
	for key, val := range acked {
		e, ok, err := s.Get(key)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatalf("key %s was acknowledged as applied but is missing after SIGKILL", key)
		}
		if string(e.Value) != val {
			t.Fatalf("key %s = %q, acknowledged %q", key, e.Value, val)
		}
	}
	t.Logf("%d acknowledged applies across 15 kills, %d keys in store", len(acked), mustStats(t, s).Keys)
}

func mustStats(t *testing.T, s *Store) Stats {
	st, err := s.Stats()
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// TestHelperSinkChild is the child side of TestSIGKILLDurability. Each child
// also re-applies some of the previous child's keys, so a repeat after a
// crash is exercised too: those must come back not applied.
func TestHelperSinkChild(t *testing.T) {
	path := os.Getenv("DTQ_SINK_CHILD")
	if path == "" {
		t.Skip("helper process")
	}
	start, _ := strconv.Atoi(os.Getenv("DTQ_SINK_START"))
	var s *Store
	var err error
	// The previous child's lock is released by the kernel when it dies,
	// but the parent may start us a moment before that happens.
	for i := 0; i < 200; i++ {
		if s, err = Open(path); !errors.Is(err, ErrLocked) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(2)
	}
	if start > 0 {
		for i := start - 10_000; i < start-10_000+5; i++ {
			r, err := s.Apply(fmt.Sprintf("k%d", i), []byte("retry"))
			if err != nil || r.Applied {
				fmt.Fprintf(os.Stderr, "re-apply of k%d: applied=%v err=%v\n", i, r.Applied, err)
				os.Exit(3)
			}
		}
	}
	for i := start; ; i++ {
		key, val := fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)
		if _, err := s.Apply(key, []byte(val)); err != nil {
			fmt.Fprintln(os.Stderr, "apply:", err)
			os.Exit(2)
		}
		// Printed only after Apply returned: the effect is durable.
		fmt.Printf("%s %s\n", key, val)
	}
}
