package chaos

import (
	"strings"
	"testing"

	"dtq/queue"
	"dtq/sink"
)

// goodRun is a small run that upholds every invariant:
//
//	t1: worker 100 killed between effect and ack; worker 102 retries, absorbed.
//	t2: worker 101 acks, then is killed.
//	t3: poison; worker 103 killed after claiming it; dead after 3 attempts.
//	t4: worker 106 applies, loses its lease, worker 107 retries, absorbed;
//	    then zombie 105 (frozen during attempt 1) wakes and is absorbed too.
func goodRun() Input {
	return Input{
		Tasks: []Task{
			{Key: "k1", ID: "t1"}, {Key: "k2", ID: "t2"}, {Key: "k3", ID: "t3", Poison: true}, {Key: "k4", ID: "t4"},
		},
		MaxAttempts: 3,
		Stats:       queue.Stats{Done: 3, Dead: 1},
		Dead:        []queue.DeadTask{{Task: queue.Task{ID: "t3", Attempts: 3}, Reason: queue.FailNacked}},
		Effects: []sink.Effect{
			{Key: "t1", Value: []byte("1 100")},
			{Key: "t2", Value: []byte("1 101")},
			{Key: "t4", Value: []byte("2 106")},
		},
		SinkDuplicates: 3,
		Events: []Event{
			{Kind: KillAtPoint, PID: 100, Task: "t1", Attempt: 1, Point: PointAfterEffect, Applied: true},
			{Kind: Absorbed, PID: 102, Task: "t1", Attempt: 2, OrigPID: 100, OrigAttempt: 1},
			{Kind: KillAtPoint, PID: 101, Task: "t2", Attempt: 1, Point: PointAfterAck, Applied: true},
			{Kind: KillAtPoint, PID: 103, Task: "t3", Attempt: 1, Point: PointAfterClaim},
			{Kind: KillRandom, PID: 104},
			{Kind: Freeze, PID: 105},
			{Kind: BrokerKill, PID: 1},
			{Kind: Unacked, PID: 106, Task: "t4"},
			{Kind: Absorbed, PID: 107, Task: "t4", Attempt: 3, OrigPID: 106, OrigAttempt: 2},
			{Kind: Absorbed, PID: 105, Task: "t4", Attempt: 1, OrigPID: 106, OrigAttempt: 2},
		},
		RequirePoints: []string{PointAfterClaim, PointAfterEffect, PointAfterAck},
		RequireKinds:  []EventKind{KillRandom, Freeze, BrokerKill, Absorbed},
	}
}

func TestVerifyAcceptsGoodRun(t *testing.T) {
	r := Verify(goodRun())
	if !r.OK() {
		t.Fatalf("violations: %v", r.Violations)
	}
	if r.Counts["kill_at_after_effect"] != 1 || r.Counts["absorbed"] != 3 || r.Counts["effects_on_a_retry"] != 1 {
		t.Fatalf("counts = %v", r.Counts)
	}
}

// Each case breaks one invariant; the verifier must say so.
func TestVerifyCatchesViolations(t *testing.T) {
	event := func(in *Input, kind EventKind, task queue.TaskID) *Event {
		for i := range in.Events {
			if in.Events[i].Kind == kind && in.Events[i].Task == task {
				return &in.Events[i]
			}
		}
		t.Fatalf("no %s event for %s", kind, task)
		return nil
	}
	drop := func(in *Input, kind EventKind, task queue.TaskID) {
		e := event(in, kind, task)
		*e = Event{Kind: "dropped"}
	}
	cases := []struct {
		name   string
		break_ func(in *Input)
		want   string
	}{
		{"task left in flight", func(in *Input) { in.Stats.InFlight = 1 }, "queue not drained"},
		{"duplicate task from enqueue retry", func(in *Input) { in.Stats.Done = 4 }, "lost or duplicated"},
		{"lost task", func(in *Input) { in.Stats.Done = 2 }, "lost or duplicated"},
		{"two keys, one task", func(in *Input) { in.Tasks[1].ID = "t1" }, "share task"},
		{"healthy task dead", func(in *Input) {
			in.Dead = append(in.Dead, queue.DeadTask{Task: queue.Task{ID: "t2", Attempts: 3}, Reason: queue.FailLeaseExpired})
			in.Stats.Dead = 2
		}, "healthy task t2 dead-lettered"},
		{"poison died early", func(in *Input) { in.Dead[0].Task.Attempts = 2 }, "dead after 2 attempts, want 3"},
		{"poison not dead", func(in *Input) { in.Dead = nil }, "poison task t3 not in the DLQ"},
		{"effect twice", func(in *Input) {
			in.Effects = append(in.Effects, sink.Effect{Key: "t2", Value: []byte("2 108")})
		}, "t2: side effect applied twice"},
		{"poison has effect", func(in *Input) {
			in.Effects = append(in.Effects, sink.Effect{Key: "t3", Value: []byte("1 103")})
		}, "poison task t3 has a side effect"},
		{"effect lost", func(in *Input) { in.Effects = in.Effects[1:] }, "t1: healthy task has no side effect"},
		{"effect for unknown task", func(in *Input) {
			in.Effects = append(in.Effects, sink.Effect{Key: "t9", Value: []byte("1 1")})
		}, "unknown task t9"},
		{"redelivered without cause", func(in *Input) { drop(in, Unacked, "t4") },
			"t4: redelivered (attempt 3) after pid 106"},
		{"absorbed log disagrees with sink", func(in *Input) { event(in, Absorbed, "t1").OrigPID = 99 },
			"sink holds 1/100"},
		// goodRun allows 2 unseen answers: one random kill, one unacked t4 attempt.
		{"sink saw more duplicates than logged", func(in *Input) { in.SinkDuplicates = 6 }, "sink counted 6"},
		{"sink saw fewer duplicates than logged", func(in *Input) { in.SinkDuplicates = 2 }, "sink counted 2"},
		{"W2 kill but no retry absorbed", func(in *Input) {
			drop(in, Absorbed, "t1")
			in.SinkDuplicates = 2
		}, "killed between effect and ack, but no retry was absorbed"},
		{"W2 kill but effect not its own", func(in *Input) {
			in.Effects[0].Value = []byte("1 102")
			event(in, Absorbed, "t1").OrigPID = 102
		}, "the sink's effect is not its own"},
		{"killed before effect, effect is its own", func(in *Input) {
			in.Tasks[2].Poison = false
			in.Dead, in.Stats = nil, queue.Stats{Done: 4}
			in.Effects = append(in.Effects, sink.Effect{Key: "t3", Value: []byte("1 103")})
		}, "killed after claim, before its effect"},
		{"acked task redelivered", func(in *Input) {
			in.Events = append(in.Events, Event{Kind: Absorbed, PID: 108, Task: "t2", Attempt: 2, OrigPID: 101, OrigAttempt: 1})
			in.SinkDuplicates = 4
		}, "t2: acked by pid 101 in attempt 1, yet redelivered"},
		{"no freeze", func(in *Input) { drop(in, Freeze, "") }, "coverage: no freeze event"},
		{"no kill after claim", func(in *Input) { event(in, KillAtPoint, "t3").Point = "elsewhere" },
			"coverage: no worker was killed at after_claim"},
		{"W2 kill that found effect applied does not count", func(in *Input) {
			event(in, KillAtPoint, "t1").Applied = false
		}, "coverage: no worker was killed at after_effect"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := goodRun()
			c.break_(&in)
			r := Verify(in)
			for _, v := range r.Violations {
				if strings.Contains(v, c.want) {
					return
				}
			}
			t.Fatalf("want a violation containing %q, got %v", c.want, r.Violations)
		})
	}
}
