package queue

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"
)

// recordingSink captures every record an engine commits.
type recordingSink struct{ recs []record }

func (s *recordingSink) append(r record) error { s.recs = append(s.recs, r); return nil }
func (s *recordingSink) close() error          { return nil }

// Replaying the records an engine emitted must rebuild an identical state.
// This is the property disk recovery depends on.
func TestReplayReproducesState(t *testing.T) {
	rec := &recordingSink{}
	e := newEngine(newState(), rec)
	rng := rand.New(rand.NewSource(1))
	var leases []Lease

	for i := 0; i < 5000; i++ {
		switch op := rng.Intn(10); {
		case op < 4:
			if _, err := e.Enqueue([]byte(fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		case op < 7:
			if c, err := e.Claim(); err == nil {
				leases = append(leases, c.Lease)
			}
		case len(leases) > 0:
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

	replayed := newState()
	for i, r := range rec.recs {
		if err := replayed.apply(r); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	if !reflect.DeepEqual(e.st, replayed) {
		t.Fatalf("replayed state differs:\n live=%+v\n replay=%+v", e.st, replayed)
	}
}

func TestApplyRejectsInconsistentRecords(t *testing.T) {
	cases := map[string][]record{
		"claim on empty":    {{kind: kindClaim, id: "t-00000001", token: 1}},
		"claim wrong head":  {{kind: kindEnqueue, seq: 1}, {kind: kindClaim, id: "t-00000009", token: 1}},
		"claim stale token": {{kind: kindEnqueue, seq: 1}, {kind: kindEnqueue, seq: 2}, {kind: kindClaim, id: "t-00000001", token: 5}, {kind: kindClaim, id: "t-00000002", token: 5}},
		"seq reuse":         {{kind: kindEnqueue, seq: 1}, {kind: kindEnqueue, seq: 1}},
		"ack not in flight": {{kind: kindAck, id: "t-00000001", token: 1}},
		"unknown kind":      {{kind: 99}},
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
