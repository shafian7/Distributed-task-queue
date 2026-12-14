// Package chaos holds the chaos harness's building blocks: a supervisor that
// signals only the exact processes it started, and a verifier that checks
// the effectively-once invariant from the final state of the queue and the
// sink plus a log of what the harness and the workers did.
package chaos

import (
	"fmt"
	"sort"
	"time"

	"dtq/queue"
	"dtq/sink"
)

// Task is one task the harness enqueued.
type Task struct {
	Key    string       // enqueue idempotency key
	ID     queue.TaskID // what the broker returned for Key
	Poison bool         // always fails, so it must end in the DLQ
}

// EventKind names what happened.
type EventKind string

const (
	// KillAtPoint: the harness SIGKILLed PID while it stalled at Point on
	// Task. Applied tells whether that attempt applied the effect itself.
	KillAtPoint EventKind = "kill_at_point"
	// KillRandom: the harness SIGKILLed worker PID at an arbitrary moment.
	KillRandom EventKind = "kill_random"
	// Freeze: the harness SIGSTOPped worker PID for longer than a lease,
	// then SIGCONTed it, making it a zombie holding stale leases.
	Freeze EventKind = "freeze"
	// BrokerKill: the harness SIGKILLed the broker (PID) and restarted it on
	// the same log.
	BrokerKill EventKind = "broker_kill"
	// Absorbed: worker PID's attempt Attempt at Task found the effect
	// already applied, by OrigPID's attempt OrigAttempt.
	Absorbed EventKind = "absorbed"
	// Unacked: worker PID reported that its attempt at Task did not end in
	// an ack (it failed, lost its lease, or the ack failed).
	Unacked EventKind = "unacked"
)

// Event is one entry in the run's log.
type Event struct {
	Kind        EventKind
	At          time.Time
	PID         int
	Task        queue.TaskID
	Attempt     int
	Point       string
	Applied     bool
	OrigPID     int
	OrigAttempt int
}

// Crash points the worker program can stall at.
const (
	PointAfterClaim  = "after_claim"
	PointAfterEffect = "after_effect" // effect applied, ack not sent: W2
	PointAfterAck    = "after_ack"
)

// Input is everything the verifier looks at.
type Input struct {
	Tasks       []Task
	MaxAttempts int
	Stats       queue.Stats
	Dead        []queue.DeadTask
	Effects     []sink.Effect
	// SinkDuplicates is the sink's count of applies it turned away.
	SinkDuplicates uint64
	Events         []Event
	// Require lists what the run must have exercised: kill points (by
	// name) and event kinds. A run that never hit them proves nothing.
	RequirePoints []string
	RequireKinds  []EventKind
}

// Report is the verifier's verdict.
type Report struct {
	Violations []string       `json:"violations"`
	Counts     map[string]int `json:"counts"`
}

// OK reports whether the run upheld every invariant.
func (r Report) OK() bool { return len(r.Violations) == 0 }

// Effect values are "attempt pid", written by the worker's demo handler.
func parseEffect(v []byte) (attempt, pid int, err error) {
	_, err = fmt.Sscanf(string(v), "%d %d", &attempt, &pid)
	return
}

// Verify checks the run. The invariants, in order:
//
//  1. Nothing is left: no pending, delayed or in-flight tasks.
//  2. Every enqueued key became exactly one task (W0: producer retries did
//     not create duplicates), and every task finished: done + dead = tasks.
//  3. The DLQ holds exactly the poison tasks, each after MaxAttempts claims.
//  4. Every healthy task has exactly one side effect; poison tasks and
//     unknown IDs have none (effectively once).
//  5. Every redelivery the sink absorbed (a later attempt finding an earlier
//     attempt's effect) followed an attempt that was never acked: its worker
//     was killed, or itself reported the attempt unacked. A redelivery of an
//     acked task would show up here. An earlier attempt finding a later
//     one's effect is a zombie (a frozen worker waking up) and is fine: the
//     sink absorbed it, and its ack will be refused.
//  6. The sink's duplicate count matches the absorbed retries the workers
//     logged, give or take sink calls whose answer the worker never saw: a
//     worker killed at a random moment, or a healthy task's attempt that
//     ended unacked (a woken zombie's call is cancelled when it finds its
//     lease lost, but the sink may already have counted it).
//  7. Kills at crash points had the expected consequences: after_claim left
//     no effect from the killed worker; after_effect left its effect and a
//     later retry was absorbed (W2 survived); after_ack saw no later
//     attempt reach the sink.
//  8. Coverage: the run exercised every required point and event kind.
func Verify(in Input) Report {
	r := Report{Counts: map[string]int{}}
	fail := func(format string, args ...any) { r.Violations = append(r.Violations, fmt.Sprintf(format, args...)) }

	// 1.
	if in.Stats.Pending != 0 || in.Stats.Delayed != 0 || in.Stats.InFlight != 0 {
		fail("queue not drained: %+v", in.Stats)
	}

	// 2.
	byID := map[queue.TaskID]Task{}
	keys := map[string]bool{}
	poison := 0
	for _, t := range in.Tasks {
		if keys[t.Key] {
			fail("key %s listed twice", t.Key)
		}
		keys[t.Key] = true
		if prev, dup := byID[t.ID]; dup {
			fail("keys %s and %s share task %s", prev.Key, t.Key, t.ID)
		}
		byID[t.ID] = t
		if t.Poison {
			poison++
		}
	}
	if got := in.Stats.Done + in.Stats.Dead; got != len(in.Tasks) {
		fail("done %d + dead %d = %d, want %d tasks (lost or duplicated tasks)",
			in.Stats.Done, in.Stats.Dead, got, len(in.Tasks))
	}

	// 3.
	dead := map[queue.TaskID]bool{}
	for _, d := range in.Dead {
		dead[d.Task.ID] = true
		t, ok := byID[d.Task.ID]
		switch {
		case !ok:
			fail("DLQ holds unknown task %s", d.Task.ID)
		case !t.Poison:
			fail("healthy task %s dead-lettered (%v after %d attempts)", d.Task.ID, d.Reason, d.Task.Attempts)
		case d.Task.Attempts != in.MaxAttempts:
			fail("poison task %s dead after %d attempts, want %d", d.Task.ID, d.Task.Attempts, in.MaxAttempts)
		}
	}
	for _, t := range in.Tasks {
		if t.Poison && !dead[t.ID] {
			fail("poison task %s not in the DLQ", t.ID)
		}
	}
	if len(in.Dead) != in.Stats.Dead {
		fail("DLQ lists %d tasks, stats say %d", len(in.Dead), in.Stats.Dead)
	}

	// 4.
	type effect struct{ attempt, pid int }
	effects := map[queue.TaskID]effect{}
	for _, e := range in.Effects {
		id := queue.TaskID(e.Key)
		if _, dup := effects[id]; dup {
			fail("%s: side effect applied twice", id)
			continue
		}
		attempt, pid, err := parseEffect(e.Value)
		if err != nil {
			fail("%s: bad effect value %q", id, e.Value)
		}
		effects[id] = effect{attempt, pid}
		t, ok := byID[id]
		switch {
		case !ok:
			fail("side effect for unknown task %s", id)
		case t.Poison:
			fail("poison task %s has a side effect", id)
		}
	}
	for _, t := range in.Tasks {
		if _, ok := effects[t.ID]; !ok && !t.Poison {
			fail("%s: healthy task has no side effect (lost)", t.ID)
		}
	}

	// Index the event log.
	type attemptKey struct {
		pid  int
		task queue.TaskID
	}
	killed := map[int]bool{} // worker PIDs the harness SIGKILLed
	unacked := map[attemptKey]bool{}
	unackedHealthy := 0
	absorbedFrom := map[attemptKey]int{} // (original pid, task) → absorbed retries
	absorbed := 0
	for _, e := range in.Events {
		switch e.Kind {
		case KillAtPoint, KillRandom:
			killed[e.PID] = true
		case Unacked:
			unacked[attemptKey{e.PID, e.Task}] = true
			if t, ok := byID[e.Task]; ok && !t.Poison {
				unackedHealthy++
			}
		case Absorbed:
			absorbed++
			absorbedFrom[attemptKey{e.OrigPID, e.Task}]++
		}
		r.Counts[string(e.Kind)]++
		if e.Kind == KillAtPoint {
			r.Counts["kill_at_"+e.Point]++
		}
	}

	// 5.
	for _, e := range in.Events {
		if e.Kind != Absorbed {
			continue
		}
		eff, ok := effects[e.Task]
		if !ok {
			continue // reported in 4
		}
		if eff.pid != e.OrigPID || eff.attempt != e.OrigAttempt {
			fail("%s: worker %d saw original effect %d/%d, sink holds %d/%d",
				e.Task, e.PID, e.OrigAttempt, e.OrigPID, eff.attempt, eff.pid)
		}
		if e.Attempt <= e.OrigAttempt {
			continue // a zombie, not a redelivery
		}
		if !killed[e.OrigPID] && !unacked[attemptKey{e.OrigPID, e.Task}] {
			fail("%s: redelivered (attempt %d) after pid %d applied its effect in attempt %d, but that pid "+
				"was not killed and never reported the attempt unacked", e.Task, e.Attempt, e.OrigPID, e.OrigAttempt)
		}
	}

	// 6.
	unseen := r.Counts[string(KillRandom)] + unackedHealthy
	if uint64(absorbed) > in.SinkDuplicates || in.SinkDuplicates > uint64(absorbed+unseen) {
		fail("workers logged %d absorbed retries, sink counted %d duplicates (at most %d answers unseen)",
			absorbed, in.SinkDuplicates, unseen)
	}

	// 7.
	for _, e := range in.Events {
		if e.Kind != KillAtPoint {
			continue
		}
		eff, hasEffect := effects[e.Task]
		switch e.Point {
		case PointAfterClaim:
			if hasEffect && eff.pid == e.PID {
				fail("%s: pid %d killed after claim, before its effect, yet the effect is its own", e.Task, e.PID)
			}
		case PointAfterEffect:
			if !e.Applied {
				continue
			}
			if !hasEffect || eff.pid != e.PID {
				fail("%s: pid %d killed right after applying its effect, but the sink's effect is not its own",
					e.Task, e.PID)
			}
			if absorbedFrom[attemptKey{e.PID, e.Task}] == 0 {
				fail("%s: pid %d killed between effect and ack, but no retry was absorbed", e.Task, e.PID)
			}
		case PointAfterAck:
			for _, later := range in.Events {
				if later.Kind == Absorbed && later.Task == e.Task && later.Attempt > e.Attempt {
					fail("%s: acked by pid %d in attempt %d, yet redelivered (attempt %d by pid %d)",
						e.Task, e.PID, e.Attempt, later.Attempt, later.PID)
				}
			}
		}
	}

	// 8.
	for _, p := range in.RequirePoints {
		n := 0
		for _, e := range in.Events {
			if e.Kind == KillAtPoint && e.Point == p && (p != PointAfterEffect || e.Applied) {
				n++
			}
		}
		if n == 0 {
			fail("coverage: no worker was killed at %s", p)
		}
	}
	for _, k := range in.RequireKinds {
		if r.Counts[string(k)] == 0 {
			fail("coverage: no %s event", k)
		}
	}

	r.Counts["tasks"] = len(in.Tasks)
	r.Counts["poison"] = poison
	r.Counts["done"] = in.Stats.Done
	r.Counts["dead"] = in.Stats.Dead
	r.Counts["effects"] = len(in.Effects)
	r.Counts["sink_duplicates"] = int(in.SinkDuplicates)
	later := 0
	for _, e := range effects {
		if e.attempt > 1 {
			later++
		}
	}
	r.Counts["effects_on_a_retry"] = later
	sort.Strings(r.Violations)
	return r
}
