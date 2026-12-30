package group

import (
	"sync"
	"testing"
)

// Every operation runs exactly once, never concurrently with another round,
// and is finished when Do returns.
func TestEveryOpRunsOnce(t *testing.T) {
	var (
		g    Group[*int]
		lock sync.Mutex
		wg   sync.WaitGroup
		sum  int // guarded by lock, inside run
	)
	const n = 2000
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v := 0
			g.Do(&lock, &v, func(ops []*int) {
				for _, o := range ops {
					*o++
					sum++
				}
			})
			if v != 1 {
				t.Errorf("op ran %d times", v)
			}
		}()
	}
	wg.Wait()
	if sum != n {
		t.Fatalf("%d ops ran, want %d", sum, n)
	}
}

// A panic in run must release the other callers and the lock.
func TestPanicReleasesEveryone(t *testing.T) {
	var g Group[int]
	var lock sync.Mutex
	lock.Lock() // hold the round open while callers join
	const n = 5
	panics := make(chan bool, n)
	for i := 0; i < n; i++ {
		go func() {
			defer func() { panics <- recover() != nil }()
			g.Do(&lock, i, func([]int) { panic("boom") })
		}()
	}
	for g.Waiting() != n {
	}
	lock.Unlock()
	got := 0
	for i := 0; i < n; i++ {
		if <-panics {
			got++
		}
	}
	if got != 1 {
		t.Fatalf("%d callers panicked, want only the leader", got)
	}
	g.Do(&lock, 0, func([]int) {}) // still usable
}
