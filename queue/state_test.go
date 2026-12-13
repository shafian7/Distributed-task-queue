package queue

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"
)

// recordingSink captures every record an engine commits.
type recordingSink struct{ recs []record }

func (s *recordingSink) append(r record) error { s.recs = append(s.recs, r); return nil }
func (s *recordingSink) close() error          { return nil }

// Replaying the records an engine emitted must rebuild an identical state.
// This is the property disk recovery depends on.
func TestReplayReproducesState(t *testing.T) {
	rec := &recordingSink{}
	clk := newFakeClock()
	e := newEngine(newState(), rec, WithClock(clk.Now), WithVisibilityTimeout(5*time.Second), WithDedupWindow(10*time.Second))
	rng := rand.New(rand.NewSource(1))
	var leases []Lease

	for i := 0; i < 5000; i++ {
		switch op := rng.Intn(12); {
		case op < 2:
			if _, err := e.Enqueue([]byte(fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		case op < 4:
			// A small key pool: some retries dedupe, some keys expire and
			// are reused for a new task.
			if _, _, err := e.EnqueueIdempotent(fmt.Sprint("key-", rng.Intn(50)), []byte(fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		case op < 7:
			if c, err := e.Claim(); err == nil {
				leases = append(leases, c.Lease)
			}
		case op == 10:
			clk.Advance(time.Duration(rng.Intn(3000)) * time.Millisecond) // leases expire
		case op == 11 && len(leases) > 0:
			j := rng.Intn(len(leases))
			if l, err := e.Extend(leases[j], 5*time.Second); err == nil {
				leases[j] = l
			}
		case op < 10 && len(leases) > 0:
			j := rng.Intn(len(leases))
			l := leases[j]
			leases = append(leases[:j], leases[j+1:]...)
			if op < 9 {
				_ = e.Ack(l)
			} else {
				_ = e.Nack(l)
			}
		}
	}

	counts := map[kind]int{}
	for _, r := range rec.recs {
		counts[r.kind]++
	}
	for _, k := range []kind{kindEnqueue, kindClaim, kindAck, kindNack, kindExtend, kindExpire} {
		if counts[k] == 0 {
			t.Fatalf("workload produced no %v records: %v", k, counts)
		}
	}

	replayed := newState()
	for i, r := range rec.recs {
		if err := replayed.apply(r); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	if len(e.st.keys) < 20 {
		t.Fatalf("workload left only %d keys", len(e.st.keys))
	}
	if !reflect.DeepEqual(e.st, replayed) {
		t.Fatalf("replayed state differs:\n live=%+v\n replay=%+v", e.st, replayed)
	}
}

func TestApplyRejectsInconsistentRecords(t *testing.T) {
	cases := map[string][]record{
		"claim on empty":     {{kind: kindClaim, id: "t-00000001", token: 1}},
		"claim wrong head":   {{kind: kindEnqueue, seq: 1}, {kind: kindClaim, id: "t-00000009", token: 1}},
		"claim stale token":  {{kind: kindEnqueue, seq: 1}, {kind: kindEnqueue, seq: 2}, {kind: kindClaim, id: "t-00000001", token: 5}, {kind: kindClaim, id: "t-00000002", token: 5}},
		"seq reuse":          {{kind: kindEnqueue, seq: 1}, {kind: kindEnqueue, seq: 1}},
		"ack not in flight":  {{kind: kindAck, id: "t-00000001", token: 1}},
		"extend wrong token": {{kind: kindEnqueue, seq: 1}, {kind: kindClaim, id: "t-00000001", token: 1}, {kind: kindExtend, id: "t-00000001", token: 2}},
		"expire not leased":  {{kind: kindExpire, id: "t-00000001", token: 1}},
		"unknown kind":       {{kind: 99}},
		"key without snap":   {{kind: kindKey, key: "k", seq: 1}},
		"key empty":          {{kind: kindSnapshot, seq: 5}, {kind: kindKey, seq: 1}},
		"key beyond snap":    {{kind: kindSnapshot, seq: 5}, {kind: kindKey, key: "k", seq: 6}},
		"key twice":          {{kind: kindSnapshot, seq: 5}, {kind: kindKey, key: "k", seq: 1}, {kind: kindKey, key: "k", seq: 2}},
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
