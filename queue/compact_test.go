package queue

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// replayFile rebuilds a state from the log at path without locking it.
func replayFile(t *testing.T, path string) *state {
	t.Helper()
	st := newState()
	l, _, err := openLog(path, st)
	if err != nil {
		t.Fatalf("replay %s: %v", path, err)
	}
	l.Close()
	return st
}

// randomWorkload runs n random operations and returns the leases still held.
func randomWorkload(t *testing.T, q Queue, rng *rand.Rand, n int) []Lease {
	t.Helper()
	var leases []Lease
	for i := 0; i < n; i++ {
		switch op := rng.Intn(10); {
		case op < 2:
			if _, err := q.Enqueue([]byte(fmt.Sprint("p", i))); err != nil {
				t.Fatal(err)
			}
		case op < 4:
			if _, _, err := q.EnqueueIdempotent(fmt.Sprint("key-", rng.Intn(n/2)), []byte(fmt.Sprint("p", i))); err != nil {
				t.Fatal(err)
			}
		case op < 7:
			if c, err := q.Claim(); err == nil {
				leases = append(leases, c.Lease)
			}
		case len(leases) > 0:
			j := rng.Intn(len(leases))
			l := leases[j]
			leases = append(leases[:j], leases[j+1:]...)
			if op < 9 {
				_ = q.Ack(l)
			} else {
				_ = q.Nack(l)
			}
		}
	}
	return leases
}

// The compacted log must rebuild exactly the live state: same pending order,
// same in-flight leases, same attempts, payloads, timestamps and counters.
func TestCompactPreservesStateExactly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	d := openDisk(t, path)
	defer d.Close()
	held := randomWorkload(t, d, rand.New(rand.NewSource(7)), 3000)
	if len(held) == 0 || mustStats(t, d).Pending == 0 || mustStats(t, d).Done == 0 {
		t.Fatalf("workload too trivial: %+v, %d held", mustStats(t, d), len(held))
	}

	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	if got := replayFile(t, path); !reflect.DeepEqual(got, d.st) {
		t.Fatalf("compacted log does not rebuild the live state")
	}

	// The queue keeps working on the new file: old leases, new IDs, new tokens.
	for _, l := range held {
		if err := d.Ack(l); err != nil {
			t.Fatalf("Ack with lease from before compaction: %v", err)
		}
	}
	id := mustEnqueue(t, d, "after")
	if want := taskIDFor(d.st.nextID); id != want {
		t.Fatalf("new id %s, want %s", id, want)
	}
	if got := replayFile(t, path); !reflect.DeepEqual(got, d.st) {
		t.Fatalf("appends after compaction did not land in the new log")
	}
}

func TestCompactShrinksLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	d := openDisk(t, path)
	defer d.Close()
	for i := 0; i < 500; i++ {
		mustEnqueue(t, d, "some payload")
	}
	for i := 0; i < 495; i++ {
		c := mustClaim(t, d)
		if err := d.Ack(c.Lease); err != nil {
			t.Fatal(err)
		}
	}
	before := d.LogSize()
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	after := d.LogSize()
	if st, _ := os.Stat(path); st.Size() != after {
		t.Fatalf("LogSize %d but file is %d bytes", after, st.Size())
	}
	if after*20 > before {
		t.Fatalf("log %d -> %d bytes; expected a large reduction", before, after)
	}
	t.Logf("log %d -> %d bytes", before, after)
}

// Compaction followed by a restart: counters survive, and a lease in flight
// across both keeps its token and deadline.
func TestCompactThenRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	clk := newFakeClock()
	opts := []Option{WithClock(clk.Now), WithVisibilityTimeout(time.Minute)}
	d := openDisk(t, path, opts...)
	for i := 0; i < 4; i++ {
		mustEnqueue(t, d, fmt.Sprint(i))
	}
	c1 := mustClaim(t, d)
	if err := d.Ack(c1.Lease); err != nil {
		t.Fatal(err)
	}
	c2 := mustClaim(t, d) // in flight across compaction and restart
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	d.Close()

	d = openDisk(t, path, opts...)
	defer d.Close()
	if got, want := pendingIDs(d), []TaskID{"t-00000003", "t-00000004"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("pending = %v, want %v", got, want)
	}
	if s := mustStats(t, d); s != (Stats{Pending: 2, InFlight: 1, Done: 1}) {
		t.Fatalf("Stats = %+v", s)
	}
	clk.Advance(time.Minute) // exactly at the deadline: the lease is dead
	if err := d.Ack(c2.Lease); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Ack at deadline = %v, want ErrLeaseLost", err)
	}
	if c := mustClaim(t, d); c.Lease.Token <= c2.Lease.Token {
		t.Fatalf("token %d not after %d", c.Lease.Token, c2.Lease.Token)
	}
	if id := mustEnqueue(t, d, "x"); id != "t-00000005" {
		t.Fatalf("new id = %s, want t-00000005", id)
	}
}

// A crash while writing the new file leaves a partial temp file. It must be
// ignored and removed, and the old log used as is.
func TestStaleCompactionFileIsDiscarded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	d := openDisk(t, path)
	mustEnqueue(t, d, "keep me")
	d.Close()
	if err := os.WriteFile(path+".compact", []byte("DTQLOG1\npartial garbage"), 0o644); err != nil {
		t.Fatal(err)
	}

	d = openDisk(t, path)
	defer d.Close()
	if s := mustStats(t, d); s.Pending != 1 {
		t.Fatalf("Stats = %+v, want the original task", s)
	}
	if _, err := os.Stat(path + ".compact"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale compaction file still present: %v", err)
	}
}

func TestSnapshotRecordsAreValidatedOnReplay(t *testing.T) {
	cases := map[string][]record{
		"snapshot not first":    {{kind: kindEnqueue, seq: 1}, {kind: kindSnapshot, seq: 5}},
		"task with empty id":    {{kind: kindSnapshot}, {kind: kindTask}},
		"task token past snap":  {{kind: kindSnapshot, token: 3}, {kind: kindTask, id: "t-1", token: 4}},
		"task duplicate leased": {{kind: kindSnapshot, token: 3}, {kind: kindTask, id: "t-1", token: 2}, {kind: kindTask, id: "t-1", token: 3}},
	}
	for name, recs := range cases {
		t.Run(name, func(t *testing.T) {
			s := newState()
			var err error
			for _, r := range recs {
				if err = s.apply(r); err != nil {
					break
				}
			}
			if err == nil {
				t.Fatal("want error")
			}
		})
	}
}

func TestCompactOnClosedQueue(t *testing.T) {
	d := openDisk(t, filepath.Join(t.TempDir(), "q.log"))
	d.Close()
	if err := d.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Compact after Close = %v, want ErrClosed", err)
	}
}

// Compaction keeps keys inside their window, so a producer retry after a
// compaction and a restart still dedupes, and drops expired ones.
func TestCompactKeepsLiveKeysDropsExpired(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	clk := newFakeClock()
	opts := []Option{WithClock(clk.Now), WithDedupWindow(time.Minute)}
	d := openDisk(t, path, opts...)
	old, _, _ := d.EnqueueIdempotent("old", nil)
	c := mustClaim(t, d)
	if err := d.Ack(c.Lease); err != nil { // done: only the key remembers it
		t.Fatal(err)
	}
	clk.Advance(40 * time.Second)
	recent, _, _ := d.EnqueueIdempotent("recent", nil)
	c = mustClaim(t, d)
	if err := d.Ack(c.Lease); err != nil {
		t.Fatal(err)
	}
	clk.Advance(20 * time.Second) // "old" expires now; "recent" has 40s left

	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.st.keys["old"]; ok {
		t.Fatal("expired key survived compaction")
	}
	if got := replayFile(t, path); !sameState(got, d.st) {
		t.Fatalf("compacted log does not rebuild the live state:\n live %#v\n log  %#v", *d.st, *got)
	}
	d.Close()

	d = openDisk(t, path, opts...)
	defer d.Close()
	if id, created, _ := d.EnqueueIdempotent("recent", nil); id != recent || created {
		t.Fatalf("retry after compaction+restart = %s, %v; want %s", id, created, recent)
	}
	if id, created, _ := d.EnqueueIdempotent("old", nil); id == old || !created {
		t.Fatalf("expired key = %s, %v; want a new task", id, created)
	}
}

// sameState is reflect.DeepEqual, except that an empty pending queue equals a
// nil one (draining a slice leaves it empty; replay never creates it).
func sameState(a, b *state) bool {
	ca, cb := *a, *b
	if len(ca.pending) == 0 {
		ca.pending = nil
	}
	if len(cb.pending) == 0 {
		cb.pending = nil
	}
	if len(ca.delayed) == 0 {
		ca.delayed = nil
	}
	if len(cb.delayed) == 0 {
		cb.delayed = nil
	}
	return reflect.DeepEqual(&ca, &cb)
}

// Delayed and dead-lettered tasks survive compaction and restart exactly:
// ready times, attempts, reasons and times of death included.
func TestCompactKeepsDelayedAndDeadTasks(t *testing.T) {
	path := filepath.Join(t.TempDir(), "q.log")
	clk := newFakeClock()
	opts := []Option{WithClock(clk.Now), WithVisibilityTimeout(2 * time.Second),
		WithRetryPolicy(RetryPolicy{MaxAttempts: 3, BaseDelay: time.Second, MaxDelay: 8 * time.Second, Jitter: 0.3})}
	d := openDisk(t, path, opts...)
	rng := rand.New(rand.NewSource(11))
	var leases []Lease
	for i := 0; i < 3000; i++ {
		switch op := rng.Intn(10); {
		case op < 3:
			mustEnqueue(t, d, fmt.Sprint(i))
		case op < 6:
			if c, err := d.Claim(); err == nil {
				leases = append(leases, c.Lease)
			}
		case op == 6:
			clk.Advance(time.Duration(rng.Intn(1500)) * time.Millisecond)
		case op == 7:
			if ds, _ := d.Dead(); len(ds) > 0 && rng.Intn(3) == 0 {
				_ = d.Requeue(ds[0].Task.ID)
			}
		case len(leases) > 0:
			j := rng.Intn(len(leases))
			l := leases[j]
			leases = append(leases[:j], leases[j+1:]...)
			if op == 8 {
				_ = d.Ack(l)
			} else {
				_ = d.Nack(l)
			}
		}
	}
	st := mustStats(t, d)
	if len(d.st.delayed) == 0 || st.Dead == 0 || st.InFlight == 0 {
		t.Fatalf("workload too trivial: %+v, %d delayed", st, len(d.st.delayed))
	}
	beforeRestart := replayFile(t, path) // the uncompacted log
	if !sameState(beforeRestart, d.st) {
		t.Fatal("uncompacted log does not rebuild the live state")
	}
	if err := d.Compact(); err != nil {
		t.Fatal(err)
	}
	if got := replayFile(t, path); !sameState(got, d.st) {
		t.Fatalf("compacted log does not rebuild the live state")
	}
	deadBefore, _ := d.Dead()
	d.Close()

	d = openDisk(t, path, opts...)
	defer d.Close()
	if got := mustStats(t, d); got != st {
		t.Fatalf("Stats after restart = %+v, want %+v", got, st)
	}
	deadAfter, _ := d.Dead()
	if !reflect.DeepEqual(deadAfter, deadBefore) {
		t.Fatalf("dead-letter queue changed across restart:\n%+v\n%+v", deadBefore, deadAfter)
	}
	t.Logf("%+v, %d delayed tasks in the log", st, len(d.st.delayed))
}
