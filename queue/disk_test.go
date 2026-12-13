package queue

import (
	"bufio"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"dtq/internal/wal"
)

func openDisk(t *testing.T, path string, opts ...Option) *Disk {
	t.Helper()
	d, err := OpenDisk(path, opts...)
	if err != nil {
		t.Fatalf("OpenDisk: %v", err)
	}
	return d
}

func pendingIDs(d *Disk) []TaskID {
	d.mu.Lock()
	defer d.mu.Unlock()
	ids := make([]TaskID, len(d.st.pending))
	for i, t := range d.st.pending {
		ids[i] = t.ID
	}
	return ids
}

// liveIDs returns every task not yet done: pending or in flight.
func liveIDs(d *Disk) map[TaskID]bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	ids := map[TaskID]bool{}
	for _, t := range d.st.pending {
		ids[t.ID] = true
	}
	for id := range d.st.inFlight {
		ids[id] = true
	}
	return ids
}

// Everything acknowledged survives a restart. A lease held across the restart
// is still honored until its deadline (a live worker may be about to ack),
// then expires and is redelivered with its attempts counted.
func TestDiskRestartPreservesState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	clk := newFakeClock()
	opts := []Option{WithClock(clk.Now), WithVisibilityTimeout(time.Minute)}

	d := openDisk(t, path, opts...)
	for i := 1; i <= 5; i++ {
		mustEnqueue(t, d, fmt.Sprintf("payload-%d", i))
	}
	c1 := mustClaim(t, d) // t1: acked
	if err := d.Ack(c1.Lease); err != nil {
		t.Fatal(err)
	}
	c2 := mustClaim(t, d) // t2: in flight across the restart, then acked
	c3 := mustClaim(t, d) // t3: nacked
	if err := d.Nack(c3.Lease); err != nil {
		t.Fatal(err)
	}
	c4 := mustClaim(t, d) // t4: in flight across the restart, then abandoned
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	clk.Advance(30 * time.Second)
	d = openDisk(t, path, opts...)
	if got := d.Recovery(); got != (RecoveryInfo{Records: 11}) {
		t.Fatalf("Recovery = %+v, want 11 records, nothing truncated", got)
	}
	if got, want := pendingIDs(d), []TaskID{"t-00000005", "t-00000003"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("pending = %v, want %v", got, want)
	}
	if s := mustStats(t, d); s != (Stats{Pending: 2, InFlight: 2, Done: 1}) {
		t.Fatalf("Stats = %+v", s)
	}
	if err := d.Ack(c2.Lease); err != nil {
		t.Fatalf("Ack with a live lease from before the restart: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// t4's deadline passes while the queue is down.
	clk.Advance(31 * time.Second)
	d = openDisk(t, path, opts...)
	defer d.Close()
	if err := d.Ack(c4.Lease); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Ack with expired lease = %v, want ErrLeaseLost", err)
	}
	if got, want := pendingIDs(d), []TaskID{"t-00000005", "t-00000003", "t-00000004"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("pending = %v, want %v", got, want)
	}
	attempts := map[TaskID]int{}
	for _, tk := range d.st.pending {
		attempts[tk.ID] = tk.Attempts
	}
	if attempts["t-00000003"] != 1 || attempts["t-00000004"] != 1 || attempts["t-00000005"] != 0 {
		t.Fatalf("attempts = %v", attempts)
	}
	c := mustClaim(t, d)
	if c.Task.ID != "t-00000005" || string(c.Task.Payload) != "payload-5" || c.Task.EnqueuedAt.IsZero() {
		t.Fatalf("claimed %+v", c.Task)
	}
	if c.Lease.Token <= c4.Lease.Token {
		t.Fatalf("token went backwards across restart: %d after %d", c.Lease.Token, c4.Lease.Token)
	}
	if s := mustStats(t, d); s.Done != 2 {
		t.Fatalf("Done = %d, want 2", s.Done)
	}
}

func TestDiskSecondOpenIsLocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	d := openDisk(t, path)
	if _, err := OpenDisk(path); !errors.Is(err, ErrLocked) {
		t.Fatalf("second OpenDisk = %v, want ErrLocked", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	openDisk(t, path).Close()
}

// A failed open must release the lock, or the queue could never be reopened
// after an operator repairs the log.
func TestDiskCorruptLogRefusesAndReleasesLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	ends := writeLog(t, path, sampleRecords())
	data, _ := os.ReadFile(path)
	data[ends[0]+wal.HeaderSize] ^= 0xFF // damage record 2; records 3..6 follow
	os.WriteFile(path, data, 0o644)

	for i := 0; i < 2; i++ {
		if _, err := OpenDisk(path); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("OpenDisk attempt %d = %v, want ErrCorrupt", i+1, err)
		}
	}
}

// TestHelperChildWorkload is not a real test: TestSIGKILLDurability runs the
// test binary again with DTQ_CHILD_LOG set, and this becomes the child. It
// prints each operation only after the call has returned success.
func TestHelperChildWorkload(t *testing.T) {
	path := os.Getenv("DTQ_CHILD_LOG")
	if path == "" {
		t.Skip("helper process for TestSIGKILLDurability")
	}
	compactEvery, _ := strconv.Atoi(os.Getenv("DTQ_CHILD_COMPACT_EVERY"))
	q, err := OpenDisk(path)
	if err != nil {
		fmt.Println("ERR", err)
		os.Exit(2)
	}
	deadline := time.Now().Add(60 * time.Second) // never outlive a dead parent for long
	for i := 0; time.Now().Before(deadline); i++ {
		id, err := q.Enqueue([]byte(fmt.Sprint(i)))
		if err != nil {
			fmt.Println("ERR", err)
			os.Exit(2)
		}
		fmt.Println("E", id)
		if i%3 == 2 {
			if c, err := q.Claim(); err == nil && q.Ack(c.Lease) == nil {
				fmt.Println("A", c.Task.ID)
			}
		}
		if compactEvery > 0 && i%compactEvery == compactEvery-1 {
			if err := q.Compact(); err != nil {
				fmt.Println("ERR", err)
				os.Exit(2)
			}
		}
	}
	os.Exit(3) // the parent should have killed us long ago
}

// Kill a writer process with SIGKILL at a random moment, three times over the
// same log. Every enqueue and ack the child reported must survive.
//
// The child may also have completed one operation it never got to report
// (killed between the fsync and the print), so each round allows exactly one
// unreported enqueue and one unreported ack, and no more.
func TestSIGKILLDurability(t *testing.T) { runKillRounds(t, 0) }

// Same, but the child compacts every 7 operations, so many kills land inside
// a compaction: while writing the new file, around the rename, or after.
func TestSIGKILLDuringCompaction(t *testing.T) { runKillRounds(t, 7) }

func runKillRounds(t *testing.T, compactEvery int) {
	if os.Getenv("DTQ_CHILD_LOG") != "" {
		t.Skip("running as child")
	}
	const rounds = 3
	path := filepath.Join(t.TempDir(), "q.log")
	seed := time.Now().UnixNano()
	rng := rand.New(rand.NewSource(seed))
	t.Logf("seed %d", seed)

	enqueued := map[TaskID]bool{}
	acked := map[TaskID]bool{}
	for round := 1; round <= rounds; round++ {
		killAt := 50 + rng.Intn(250)
		cmd := exec.Command(os.Args[0], "-test.run=^TestHelperChildWorkload$", "-test.count=1")
		cmd.Env = append(os.Environ(), "DTQ_CHILD_LOG="+path, fmt.Sprintf("DTQ_CHILD_COMPACT_EVERY=%d", compactEvery))
		var stderr strings.Builder
		cmd.Stderr = &stderr
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}

		// Read until EOF even after the kill: lines already written by the
		// child describe operations that really completed.
		sc := bufio.NewScanner(out)
		var seen int
		var childErr string
		for sc.Scan() {
			kind, id, _ := strings.Cut(sc.Text(), " ")
			switch kind {
			case "E":
				enqueued[TaskID(id)] = true
				if seen++; seen == killAt {
					// SIGKILL to the exact PID we spawned, never a name match.
					if err := cmd.Process.Kill(); err != nil {
						t.Fatalf("kill pid %d: %v", cmd.Process.Pid, err)
					}
				}
			case "A":
				acked[TaskID(id)] = true
			case "ERR":
				childErr = sc.Text()
			}
		}
		_ = cmd.Wait()
		ws, _ := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
			t.Fatalf("round %d: child was not SIGKILLed (state %v) %s\nstderr:\n%s", round, cmd.ProcessState, childErr, stderr.String())
		}
		midCompaction := ""
		if _, err := os.Stat(path + ".compact"); err == nil {
			midCompaction = " (mid-compaction: temp file left behind)"
		}
		t.Logf("round %d: killed pid %d after %d enqueues%s", round, cmd.Process.Pid, seen, midCompaction)
	}

	d := openDisk(t, path)
	defer d.Close()
	// In-flight counts as present: a task the child claimed just before being
	// killed stays leased until its deadline.
	pending := liveIDs(d)
	done := mustStats(t, d).Done

	for id := range acked {
		if pending[id] {
			t.Errorf("%s was acked but came back as pending", id)
		}
	}
	if done < len(acked) || done > len(acked)+rounds {
		t.Errorf("done = %d, reported acks = %d (allowed up to %d unreported)", done, len(acked), rounds)
	}
	unreportedAcks := done - len(acked)
	var missing []TaskID
	for id := range enqueued {
		if !acked[id] && !pending[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) > unreportedAcks {
		t.Errorf("reported enqueues lost: %v (only %d could be unreported acks)", missing, unreportedAcks)
	}
	var extra int
	for id := range pending {
		if !enqueued[id] {
			extra++
		}
	}
	if extra > rounds {
		t.Errorf("%d unreported tasks in the queue, at most %d allowed", extra, rounds)
	}
	t.Logf("recovered: %d pending, %d done; reported %d enqueues, %d acks", len(pending), done, len(enqueued), len(acked))
}

// Keys come back from a plain (uncompacted) log on restart.
func TestDiskRestartKeepsKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	d := openDisk(t, path)
	id, _, err := d.EnqueueIdempotent("order-1", []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	d.Close()
	d = openDisk(t, path)
	defer d.Close()
	if got, created, err := d.EnqueueIdempotent("order-1", []byte("x")); err != nil || created || got != id {
		t.Fatalf("retry after restart = %s, %v, %v; want %s", got, created, err, id)
	}
	if s := mustStats(t, d); s.Pending != 1 {
		t.Fatalf("Stats = %+v", s)
	}
}
