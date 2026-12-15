# distributed-task-queue

A distributed task queue in Go that aims for **effectively-once execution under
worker failure**, and proves it with a chaos test that kills workers at the worst
possible moments.

> **Status:** all seven planned phases are done (see [Roadmap](#roadmap)).
> The known limit is throughput: the broker fsyncs one record at a time
> (see [Benchmarks](#benchmarks)).

## Why "effectively-once"

Exactly-once *delivery* is impossible: a worker can always crash after doing the
work but before reporting it. What the queue can guarantee is:

- **at-least-once execution**: leases plus redelivery mean no task is lost, and
- **at-most-once side effects**: idempotency keys mean a retry doesn't repeat
  what already happened.

Together these give *effectively-once*. The chaos verifier checks this invariant:
**every enqueued task's side effect is applied exactly once, and every task ends
either completed or in the dead-letter queue.**

## Failure modes this defends against

```
enqueue ──► [W0] ──► claim/lease ──► [W1] ──► side effect ──► [W2] ──► ack ──► [W3]
                         ▲                                                    │
                         └──────────── lease expires → redeliver ◄────────────┘
```

| Window | Failure | Defense |
|---|---|---|
| W0 | Crash before an enqueue is durable, or its response is lost | fsync before `Enqueue` returns; producer retries with an enqueue idempotency key |
| Claim race | Two workers take the same task | Atomic claim under a single writer |
| W1 | Worker dies holding a lease | Visibility timeout, then redelivery |
| **W2** | Worker dies after the side effect, before the ack | Idempotency key committed atomically with the effect |
| Zombie | A paused worker wakes after its lease moved on | Monotonic fencing tokens; stale acks are rejected |
| W3 | Torn or partial write to the log | CRC-framed log; torn tail truncated on recovery |
| Poison task | A task that always fails or crashes its worker | Attempts counted at claim time, backoff, DLQ |

W2 is the hard window, so the chaos harness injects crashes exactly there
rather than relying on random timing.

## Architecture

```
worker ─┐
worker ─┼── HTTP ──► broker ──► write-ahead log
worker ─┘            (only writer; owns leases and the clock)
```

One broker process owns the store. Workers are HTTP clients: they claim a
task, do the work, then ack or nack it. If a worker dies, its lease expires
and the broker hands the task to someone else. Because only the broker's
clock decides expiry, workers' clocks can be wrong without breaking anything.

## Design

- **State machine.** Every change is a `record` (enqueue, claim, ack, nack)
  applied by a pure state machine (`queue/state.go`) that does no I/O and reads
  no clocks. Replaying the same records always rebuilds the same state.
- **Engine.** `queue/engine.go` turns API calls into records and hands each one
  to a sink. A record is applied **only after the sink accepts it**, so memory
  never runs ahead of disk. On any storage error the queue fails stop.
- **Write-ahead log.** `internal/wal` is a generic crash-safe log of opaque
  records, shared by the queue and the effects sink. It stores frames as
  `[length u32][crc32c u32][body]`, where the CRC also covers the length. Each
  append is fsynced before it returns. On open:
  - a torn or zero-filled tail is truncated;
  - damage followed by valid data refuses to open, rather than silently drop
    records that may already have been acknowledged.
- **Disk queue.** `OpenDisk` replays the log to rebuild state. A lock file
  stops two processes from appending to the same log. Leases survive a
  restart, so a worker that is still running can ack after the broker comes
  back; abandoned leases simply expire.
- **Compaction.** `Compact` rewrites the log as one `snapshot` record plus one
  record per live task, dropping finished work. It writes a temp file, fsyncs
  it, renames it over the log, then fsyncs the directory. A crash at any point
  leaves either the complete old log or the complete new one, and a leftover
  temp file is deleted on open. Leases stay valid across compaction.
- **Broker.** `broker.NewServer` serves any `queue.Queue` over HTTP/JSON;
  `broker.Client` implements `queue.Queue` against it, mapping wire error codes
  back to the queue's errors so `errors.Is` works remotely. The client never
  retries on its own: a lost request may or may not have been applied, and
  only the caller can decide (enqueue keys and the sink make retries safe).
  `cmd/broker` adds a background reaper, size-gated periodic compaction, and
  clean shutdown on SIGTERM.
- **Worker.** `worker.Run` claims tasks, runs the handler, and acks or nacks.
  A background renewer extends the lease every third of its length, timed on
  the worker's own clock from the lease's `TTL`, so clock skew can't lose
  leases. If the lease is lost, the handler's context is cancelled and the
  result is not acked. Panics become nacks; SIGTERM finishes in-flight tasks.
- **Effects sink (idempotency).** `sink.Store` is where side effects land.
  `Apply(key, value)` checks whether the key was already applied, records the
  effect, and fsyncs, all under one lock: there is no instant when the effect
  exists but the key doesn't, or the reverse. The first call returns
  `Applied: true`; every later call with the same key returns `Applied: false`
  plus the **original** effect and writes nothing. That makes a worker that
  dies after its side effect but before its ack (window W2) harmless: the
  redelivered task's retry is absorbed. `cmd/sink` serves it over HTTP, and
  retrying `Apply` with the same key after a lost response is always safe.
- **Enqueue idempotency keys.** A producer whose `Enqueue` response was lost
  can't tell whether the task exists. `EnqueueIdempotent(key, payload)`
  makes the retry safe. The first call creates the task; any later call with
  the same key returns the same task ID with `created == false`, even after
  the task is done. Keys are remembered for a dedup window (default 1 hour,
  `WithDedupWindow`) measured from the first enqueue, on the queue's clock.
  Like a lease, a key is dead at the instant its window ends. Compaction
  keeps live keys and drops expired ones, which bounds key memory on the
  disk queue.
- **Leases, visibility timeout and fencing.** `Claim` returns a `Lease` with a
  strictly increasing token and a deadline (default 30s,
  `WithVisibilityTimeout`). The deadline is authoritative: at that instant the
  lease is dead, and `Ack`/`Nack`/`Extend` fail with `ErrLeaseLost` even if
  nobody else has claimed the task yet. An expired lease counts as a failed
  attempt (see retries below) on the next `Claim` or `Reap`.
  `Extend` renews a live lease for long-running work. Only the queue's clock
  decides expiry (injectable with `WithClock`), and the deadline is stored in
  the log, so replay stays deterministic.
- **Retries, backoff and the dead-letter queue.** `WithRetryPolicy` sets
  `MaxAttempts`, `BaseDelay`, `MaxDelay` and `Jitter`. A failed attempt (a
  `Nack`, or a lease that expired because the worker crashed or hung) waits
  `BaseDelay·2^(attempt−1)`, capped at `MaxDelay` and spread by up to
  `Jitter`, in a "delayed" list ordered by ready time. Delayed tasks never
  block other work. Once a task's wait is over, the next `Claim` moves it to
  the tail of the queue; that claim record carries the time, so this needs
  no extra writes. The engine draws the jitter once and logs the resulting
  ready time, so replay needs neither a clock nor a random source.

  After `MaxAttempts` claims, the next failure moves the task to the
  **dead-letter queue** with its reason (`nacked` or `lease_expired`) and
  time of death. Attempts are counted at claim time, so a task that crashes
  its worker every time ends up there too. `Dead()` lists the DLQ,
  `Requeue(id)` sends a task back with its attempts reset, and
  `DeleteDead(id)` discards it. `Stats` reports `Delayed` and `Dead`.

  The zero policy (the library default) retries immediately with no limit.
  The broker exposes the DLQ as `GET /v1/dead`, `POST /v1/dead/requeue` and
  `POST /v1/dead/delete`. The broker program does turn retries on by
  default: 5 attempts, backoff from 1s doubling to at most 1m, jitter 0.5
  (flags `-max-attempts`, `-backoff-base`, `-backoff-max`,
  `-backoff-jitter`; a bad combination is refused at startup).

## Usage (current API)

Run a broker (writes its log under `data/`):

```sh
go run ./cmd/broker -addr :8080 -data data/queue.log -visibility 30s \
  -max-attempts 5 -backoff-base 1s -backoff-max 1m -backoff-jitter 0.5
```

Run the effects sink:

```sh
go run ./cmd/sink -addr :8081 -data data/sink.log
```

Run workers. Each applies its task's side effect to the sink with the task
ID as the idempotency key; the demo payload is
`{"work_ms": 50, "fail_attempts": 0}`:

```sh
go run ./cmd/worker -broker http://localhost:8080 -sink http://localhost:8081 -concurrency 4
```

Or use the queue directly from Go:

```go
q := broker.NewClient("http://localhost:8080", nil)
// In-process alternatives with the same interface:
//   q, err := queue.OpenDisk("data/queue.log")
//   q := queue.NewMemory()
if err != nil { /* ErrLocked, ErrCorrupt, ... */ }
defer q.Close()

id, _ := q.Enqueue([]byte("send-welcome-email:42")) // durable once it returns

// Safe to retry after a timeout: the same key always yields the same task.
id, created, _ := q.EnqueueIdempotent("welcome-email:user-42", []byte("..."))

c, err := q.Claim() // queue.ErrEmpty when nothing is available
if err != nil { /* ... */ }

// Long task? Renew before c.Lease.Deadline:
//   lease, err := q.Extend(c.Lease, 30*time.Second)

if doWork(c.Task) == nil {
    q.Ack(c.Lease)  // done, removed permanently; ErrLeaseLost if it expired
} else {
    q.Nack(c.Lease) // back to the tail of the queue; Attempts keeps counting
}
```

## The chaos harness

```sh
docker compose run --rm --build chaos            # 500 tasks, 6 workers
docker compose run --rm chaos -seed 42 -tasks 2000
```

`cmd/chaos` starts a broker, a sink and a pool of workers as **its own child
processes** inside one container, feeds the queue, and attacks until every
task is done or dead-lettered:

- **Kill at a crash point.** Workers run with `-chaos-prob`, which makes
  them sometimes log `chaos point` and stall at `after_claim`,
  `after_effect` (effect applied, ack not sent: W2) or `after_ack`. The
  harness reads the line and SIGKILLs that exact worker while it stalls,
  so kills land in the hard window on purpose, not by luck. The first stall
  at each point is always killed, so every run covers all three.
- **Random kill:** SIGKILL a worker at whatever it is doing.
- **Freeze:** SIGSTOP a worker for longer than a lease, then SIGCONT it.
  Its tasks are redelivered meanwhile, and it wakes up as a zombie.
- **Broker kill:** SIGKILL the broker and restart it on the same log and
  address while the producer is still enqueueing (retrying under
  idempotency keys, which covers W0) and workers are mid-task.

Every killed worker is replaced. **Process safety:** every signal goes
through `chaos.Supervisor`, which refuses any PID it did not start or that
has already exited, so nothing is signalled by name or pattern and a
recycled PID can't be hit. The Compose service has no network, no
capabilities, a read-only root filesystem and an unprivileged user.

When the queue drains, `chaos.Verify` checks, from the broker's final state,
the sink's effects and the run's event log:

1. nothing is left pending, delayed or in flight;
2. each enqueue key became exactly one task, and done + dead = tasks;
3. the DLQ holds exactly the poison tasks, each after `max-attempts` claims;
4. every healthy task has **exactly one** side effect; poison tasks none;
5. every redelivery the sink absorbed followed an attempt that was never
   acked (its worker was killed, or reported a failure, lost lease or
   failed ack). A redelivered *acked* task would fail here;
6. the sink's duplicate count matches the absorbed retries workers logged,
   within the sink answers a worker provably never saw;
7. kills had the expected consequences: after `after_claim` the killed
   worker left no effect; after `after_effect` the effect is its own **and**
   a later retry was absorbed (W2 survived); after `after_ack` no later
   attempt reached the sink;
8. coverage: all three crash points, random kills, freezes, broker kills
   and absorbed retries actually happened.

It prints a JSON report, exits 1 on any violation, and keeps all logs in
`chaos-out/run-<time>-<seed>/`. A typical run (about 10s): 500 tasks, about
47 kills at crash points (16 between effect and ack), 11 random kills,
2 freezes, 3 broker kills, about 20 retries absorbed, zero violations. Two
deliberate bugs are each caught: a sink key per attempt, and acking a task
before running it.

## Benchmarks

```sh
docker compose run --rm --build bench              # 1, 4 and 16 workers
docker compose run --rm bench -work-ms 10          # with 10ms of work per task
```

`cmd/bench` starts a fresh broker and sink for each worker count (each
worker process runs one task at a time). It measures **throughput** by
draining a 3,000-task backlog, timed from the first side effect to the last
in the sink, then **latency** by enqueueing 2,000 tasks at a steady half of
that throughput, timed from each task's scheduled enqueue to its effect.
Every task is fully durable: four fsyncs (enqueue, claim, ack, effect).

Results on a MacBook Air, Docker Desktop, 4 CPUs, data on a Docker volume:

| work per task | workers | throughput (tasks/s) | latency at (tasks/s) | p50 (ms) | p99 (ms) |
|--:|--:|--:|--:|--:|--:|
| 0 | 1 | 657 | 329 | 2.5 | 78.7 |
| 0 | 4 | 627 | 314 | 2.5 | 260.0 |
| 0 | 16 | 445 | 222 | 2.8 | 94.9 |
| 10ms | 1 | 67 | 33 | 16.0 | 20.6 |
| 10ms | 4 | 312 | 156 | 12.6 | 98.6 |
| 10ms | 16 | 406 | 203 | 14.0 | 1367.2 |

What this shows:

- **The broker's fsyncs are the ceiling.** An fsync on this volume takes
  about 0.29ms at the median, so four per task allow roughly 800 tasks/s.
  The broker fsyncs one record at a time under one lock, so with empty tasks
  more workers only queue up behind it. With 10ms of work, workers scale
  (4 give 4.6x one) until they hit the same ceiling around 400–650 tasks/s.
- **The tails are likely disk stalls.** The same probe saw occasional fsyncs
  of up to about 290ms, which stop a serial broker completely. Runs vary a
  lot: a repeat of the empty-task run gave 429, 317 and 326 tasks/s, with
  p99 up to 1.3s.
- **Group commit** (one fsync per batch of concurrent requests) is the
  standard fix and the next roadmap item.

## Running the tests

You don't need Go installed: tests run in a `golang:1.25` container.

```sh
./scripts/test.sh        # gofmt check, go vet, go test -race
./scripts/test.sh -v     # verbose
```

Highlights:

- **Contract suite** (`queue/queuetest`): 35 behaviors every backend must
  have, including a 16-goroutine claim race, the lease-expiry rules, and the
  exact backoff schedule (no task is claimable a nanosecond before its wait
  ends). It runs against the memory queue, the disk queue, and the HTTP
  client in front of each (70 runs through a real HTTP server). Four
  deliberate bugs are each caught: ignoring the ready time, allowing one
  extra attempt before the DLQ, skipping backoff for crashed workers, and
  compaction dropping the DLQ.
- **Replay test** (`queue/state_test.go`): 5,000 random operations (including
  keyed enqueues that dedupe, expire and are reused, jittered backoff,
  dead-lettering, requeue and delete), replayed,
  must rebuild identical state.
- **Torn-write test** (`internal/wal/wal_test.go`): the log is cut at **every byte
  offset**, and each cut must recover exactly the complete records before it.
- **SIGKILL test** (`queue/disk_test.go`): a child process enqueues and acks
  as fast as it can and is SIGKILLed (by its exact PID) at a random moment,
  three times over the same log. Every operation it reported must survive.
  This covers process death. Power loss also depends on fsync reaching the
  disk, which a test inside a container can't simulate. A second variant
  compacts every 7 operations; in testing, about 1 kill in 15 lands inside a
  compaction.
- **Sink tests** (`sink/`): 64 goroutines race to apply the same key; exactly
  one may apply (releasing the lock between check and write makes 17 of 32
  apply). A child SIGKILLed 15 times mid-stream must keep every key it was
  told was applied, and the next child must be told "already applied".
- **Compaction test** (`queue/compact_test.go`): after 3,000 random operations,
  replaying the compacted log must rebuild a state identical to the live one.
  Live keys, delayed tasks and dead tasks must survive compaction and a
  restart exactly; expired keys must be dropped.
- **Multi-process test** (`e2e/`): builds the real binaries, runs a broker, a
  sink and 4 workers on 300 tasks, and SIGKILLs a random worker 6 times (by
  exact PID, from a registry of processes the test started), replacing each
  one. Every task must have **exactly one** side effect in the sink, and
  every retry the sink absorbed must follow an attempt that was never acked.
  With one sink key per attempt (a deliberate bug) it fails with 301 effects
  for 300 tasks.
- **Chaos run** (`cmd/chaos`): a small but complete harness run (150 tasks,
  every attack kind) inside the test suite, which must verify clean. A tiny
  benchmark run (`cmd/bench`) checks its numbers are sane. The
  verifier itself is unit-tested against 22 broken runs, one per way an
  invariant can fail, and the supervisor against signalling this process,
  its parent, PID 1 and an exited process.
- **Poison-task test** (`e2e/`): real broker, sink and 2 workers with
  `-max-attempts 3`, a 300ms backoff base and no jitter. Two tasks that
  always fail must land in the DLQ after exactly 3 attempts, at least 300ms
  then 600ms apart, with no side effect; a task that succeeds on its last
  attempt must complete. After a broker SIGKILL and restart the DLQ is
  intact, and requeue and delete work.

## Roadmap

- [x] **1. In-memory queue**: claim/ack API, fencing tokens, contract tests
- [x] **2. Disk persistence**: replayable state machine, CRC-framed log,
  SIGKILL durability test, crash-safe compaction
- [x] **3. Multi-worker** with leases and visibility timeout: broker HTTP API,
  worker loop with lease renewal, multi-process kill test
- [x] **4. Idempotency layer**: effects sink with atomic apply-once, enqueue
  idempotency keys with a dedup window
- [x] **5. Dead-letter queue** with exponential backoff and jitter;
  requeue/delete; poison-task test with real processes
- [x] **6. Chaos harness and invariant verifier**: crash points, exact-PID
  supervisor, 8 invariants, all inside Docker Compose
- [x] **7. Benchmarks**: throughput and p50/p99 latency at 1, 4 and 16 workers
- [ ] Next: group commit in the broker (one fsync per batch of concurrent
  requests), which the benchmark shows is the throughput limit

## Layout

```
cmd/broker/     the broker program: HTTP server, reaper, compaction, retry flags
cmd/sink/       the effects sink program
cmd/worker/     the worker program; its demo handler applies effects to the sink
cmd/chaos/      the chaos harness program
cmd/bench/      the benchmark program
chaos/          process supervisor (exact PIDs only) and invariant verifier
compose.yaml    contained chaos and benchmark runs (with Dockerfile)
e2e/            multi-process tests that run the real binaries
internal/wal/   checksummed write-ahead log, torn-tail recovery, lock file
sink/           idempotent effects store, HTTP server and client
worker/         claim/handle/ack loop with background lease renewal
broker/
  protocol.go   wire types and error codes
  server.go     HTTP handler over any queue.Queue
  client.go     queue.Queue implemented against a broker
queue/
  queue.go      public API: Queue, Task, Lease, errors
  options.go    visibility timeout, clock, dedup window and retry options
  retry.go      RetryPolicy, backoff schedule, dead-letter types
  state.go      deterministic state machine over records
  engine.go     Queue implementation over a pluggable sink
  memory.go     in-memory backend
  disk.go       disk backend: replay, compaction
  codec.go      queue record encoding inside the write-ahead log
  worker.go     ProcessOne helper
  queuetest/    the contract suite, importable by any backend
scripts/
  test.sh       containerized test runner
```
