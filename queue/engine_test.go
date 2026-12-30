package queue

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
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
func (s *failingSink) flush() error { return nil }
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
	if err := e.Ack(c.Lease); !errors.Is(err, errDisk) {
		t.Fatalf("Ack = %v, want errDisk", err)
	}
	if _, err := e.Stats(); !errors.Is(err, errDisk) {
		t.Fatalf("Stats after failure = %v, want errDisk", err)
	}
	if _, err := e.Claim(); !errors.Is(err, errDisk) {
		t.Fatalf("Claim after failure = %v, want errDisk", err)
	}
	if _, err := e.Enqueue(nil); !errors.Is(err, errDisk) {
		t.Fatalf("Enqueue after failure = %v, want errDisk", err)
	}
}

// gateSink blocks each flush until the test lets it finish with a result.
type gateSink struct {
	appended int
	flushing chan int   // receives the records in each flush as it starts
	result   chan error // the flush's outcome
}

func newGateSink() *gateSink {
	return &gateSink{flushing: make(chan int), result: make(chan error)}
}

func (s *gateSink) append(record) error { s.appended++; return nil }
func (s *gateSink) flush() error {
	n := s.appended
	s.appended = 0
	s.flushing <- n
	return <-s.result
}
func (s *gateSink) close() error { return nil }

// startBatch gets an engine into this state: one enqueue is being flushed and
// each of fns is waiting for the next batch. It then lets the first flush
// succeed and returns with the second in progress, plus its record count and
// a channel that yields once every fn has returned.
func startBatch(t *testing.T, e *engine, s *gateSink, fns ...func()) (records int, done chan struct{}) {
	t.Helper()
	first := make(chan error, 1)
	go func() { _, err := e.Enqueue([]byte("first")); first <- err }()
	<-s.flushing

	var wg sync.WaitGroup
	for i, fn := range fns {
		wg.Add(1)
		go func() { defer wg.Done(); fn() }()
		// Wait until it has joined, so arrival order is fixed.
		for deadline := time.Now().Add(10 * time.Second); e.group.Waiting() != i+1; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("operation %d never joined the batch", i)
			}
		}
	}
	done = make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	s.result <- nil
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	return <-s.flushing, done
}

func stillWaiting(t *testing.T, done chan struct{}) {
	t.Helper()
	select {
	case <-done:
		t.Fatal("callers were answered before the flush finished")
	case <-time.After(50 * time.Millisecond):
	}
}

// Operations that arrive during a flush share the next one, and none is
// answered before it finishes.
func TestEngineGroupCommit(t *testing.T) {
	s := newGateSink()
	e := newEngine(newState(), s)
	const n = 20
	errs := make([]error, n)
	fns := make([]func(), n)
	for i := range fns {
		fns[i] = func() { _, errs[i] = e.Enqueue([]byte(fmt.Sprint(i))) }
	}
	records, done := startBatch(t, e, s, fns...)
	if records != n {
		t.Fatalf("second flush held %d records, want %d", records, n)
	}
	stillWaiting(t, done)
	s.result <- nil
	<-done
	for i, err := range errs {
		if err != nil {
			t.Errorf("op %d: %v", i, err)
		}
	}
	if st := mustStats(t, e); st.Pending != n+1 {
		t.Fatalf("Stats = %+v, want %d pending", st, n+1)
	}
}

// If a batch's flush fails, every operation in it fails, including ones that
// wrote nothing: a deduplicated enqueue would otherwise hand out the ID of a
// task that was never made durable, and ErrEmpty could rest on claims that
// never happened.
func TestEngineFailedFlushFailsWholeBatch(t *testing.T) {
	s := newGateSink()
	e := newEngine(newState(), s)
	errs := make([]error, 5)
	var id TaskID
	claim := func(i int) func() { return func() { _, errs[i] = e.Claim() } }
	records, done := startBatch(t, e, s,
		func() { _, _, errs[0] = e.EnqueueIdempotent("k", nil) },
		func() { id, _, errs[1] = e.EnqueueIdempotent("k", nil) }, // dedupes against op 0
		claim(2), claim(3),
		claim(4), // finds the queue empty
	)
	if records != 3 {
		t.Fatalf("batch held %d records, want 3 (one enqueue, two claims)", records)
	}
	stillWaiting(t, done)
	s.result <- errDisk
	<-done
	for i, err := range errs {
		if !errors.Is(err, errDisk) {
			t.Errorf("op %d = %v, want errDisk", i, err)
		}
	}
	if id != "" {
		t.Errorf("failed enqueue returned task ID %q", id)
	}
	if _, err := e.Stats(); !errors.Is(err, errDisk) {
		t.Errorf("Stats after failed flush = %v, want errDisk", err)
	}
}
