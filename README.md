# distributed-task-queue

A distributed task queue in Go that aims for **effectively-once execution under
worker failure**, and proves it with a chaos test that kills workers at the worst
possible moments.

> **Status: work in progress.** Phase 1 and part of phase 2 are done (see
> [Roadmap](#roadmap)). Features listed under later phases are planned, not built.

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
| W0 | Crash before an enqueue is durable | fsync before `Enqueue` returns |
| Claim race | Two workers take the same task | Atomic claim under a single writer |
| W1 | Worker dies holding a lease | Visibility timeout, then redelivery |
| **W2** | Worker dies after the side effect, before the ack | Idempotency key committed atomically with the effect |
| Zombie | A paused worker wakes after its lease moved on | Monotonic fencing tokens; stale acks are rejected |
| W3 | Torn or partial write to the log | CRC-framed log; torn tail truncated on recovery |
| Poison task | A task that always fails or crashes its worker | Attempts counted at claim time, backoff, DLQ |

W2 is the hard window, so the chaos harness injects crashes exactly there
rather than relying on random timing.

## Design

- **State machine.** Every change is a `record` (enqueue, claim, ack, nack)
  applied by a pure state machine (`queue/state.go`) that does no I/O and reads
  no clocks. Replaying the same records always rebuilds the same state.
- **Engine.** `queue/engine.go` turns API calls into records and hands each one
  to a sink. A record is applied **only after the sink accepts it**, so memory
  never runs ahead of disk. On any storage error the queue fails stop.
- **Write-ahead log.** `queue/wal.go` stores frames as
  `[length u32][crc32c u32][body]`, where the CRC also covers the length. Each
  append is fsynced before it returns. On open:
  - a torn or zero-filled tail is truncated;
  - damage followed by valid data refuses to open, rather than silently drop
    records that may already have been acknowledged.
- **Leases and fencing.** `Claim` returns a `Lease` carrying a strictly
  increasing token, and `Ack`/`Nack` with a stale token fail with
  `ErrLeaseLost`.

## Usage (current API)

```go
q := queue.NewMemory()

id, _ := q.Enqueue([]byte("send-welcome-email:42"))

c, err := q.Claim() // queue.ErrEmpty when nothing is available
if err != nil { /* ... */ }

if doWork(c.Task) == nil {
    q.Ack(c.Lease)  // done, removed permanently
} else {
    q.Nack(c.Lease) // back to the tail of the queue; Attempts keeps counting
}
```

## Running the tests

You don't need Go installed: tests run in a `golang:1.25` container.

```sh
./scripts/test.sh        # gofmt check, go vet, go test -race
./scripts/test.sh -v     # verbose
```

Highlights:

- **Contract suite** (`queue/contract_test.go`): every backend must pass it,
  including a 16-goroutine claim race that checks no task is handed out twice.
- **Replay test** (`queue/state_test.go`): 5,000 random operations, replayed,
  must rebuild identical state.
- **Torn-write test** (`queue/wal_test.go`): the log is cut at **every byte
  offset**, and each cut must recover exactly the complete records before it.

## Roadmap

- [x] **1. In-memory queue**: claim/ack API, fencing tokens, contract tests
- [ ] **2. Disk persistence**: survives restart
  - [x] Replayable state machine
  - [x] CRC-framed write-ahead log with torn-tail recovery
  - [ ] Disk-backed queue, restart tests, SIGKILL durability test
  - [ ] Log compaction
- [ ] **3. Multi-worker** with leases and visibility timeout
- [ ] **4. Idempotency layer**
- [ ] **5. Dead-letter queue** with exponential backoff
- [ ] **6. Chaos harness and invariant verifier**: kills workers by exact PID,
  never by name pattern, all inside Docker Compose
- [ ] **7. Benchmarks**: throughput and p50/p99 latency at 1, 4 and 16 workers

## Layout

```
queue/
  queue.go      public API: Queue, Task, Lease, errors
  state.go      deterministic state machine over records
  engine.go     Queue implementation over a pluggable sink
  memory.go     in-memory backend
  wal.go        checksummed write-ahead log and recovery
  worker.go     ProcessOne helper
scripts/
  test.sh       containerized test runner
```
