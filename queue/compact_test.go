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
	w, _, err := openWAL(path, st.apply)
	if err != nil {
		t.Fatalf("replay %s: %v", path, err)
	}
	w.close()
	return st
}

// randomWorkload runs n random operations and returns the leases still held.
func randomWorkload(t *testing.T, q Queue, rng *rand.Rand, n int) []Lease {
	t.Helper()
	var leases []Lease
	for i := 0; i < n; i++ {
		switch op := rng.Intn(10); {
		case op < 4:
			if _, err := q.Enqueue([]byte(fmt.Sprint("p", i))); err != nil {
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
	if err := os.WriteFile(path+compactSuffix, []byte("DTQLOG1\npartial garbage"), 0o644); err != nil {
		t.Fatal(err)
	}

	d = openDisk(t, path)
	defer d.Close()
	if s := mustStats(t, d); s.Pending != 1 {
		t.Fatalf("Stats = %+v, want the original task", s)
	}
	if _, err := os.Stat(path + compactSuffix); !errors.Is(err, os.ErrNotExist) {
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
