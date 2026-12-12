package queue

import (
	"errors"
	"testing"
)

// failingSink accepts n appends, then fails every one after.
type failingSink struct{ n int }

var errDisk = errors.New("disk on fire")

func (s *failingSink) append(record) error {
	if s.n == 0 {
		return errDisk
	}
	s.n--
	return nil
}
func (s *failingSink) close() error { return nil }

// After a storage failure the engine must not apply the failed record and
// must refuse all further work, even work that would not touch the sink.
func TestEngineFailsStopOnSinkError(t *testing.T) {
	e := newEngine(newState(), &failingSink{n: 2})
	if _, err := e.Enqueue([]byte("a")); err != nil {
		t.Fatal(err)
	}
	c, err := e.Claim()
	if err != nil {
		t.Fatal(err)
	}
	before := mustStats(t, e)

	if err := e.Ack(c.Lease); !errors.Is(err, errDisk) {
		t.Fatalf("Ack = %v, want errDisk", err)
	}
	if mustStats(t, e) != before {
		t.Fatalf("failed record was applied: %+v -> %+v", before, mustStats(t, e))
	}
	if _, err := e.Claim(); !errors.Is(err, errDisk) {
		t.Fatalf("Claim after failure = %v, want errDisk", err)
	}
	if _, err := e.Enqueue(nil); !errors.Is(err, errDisk) {
		t.Fatalf("Enqueue after failure = %v, want errDisk", err)
	}
}
