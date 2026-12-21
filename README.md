# distributed-task-queue

A task queue in Go that runs each task's side effect **exactly once, even when
workers crash mid-task**, and a chaos harness that proves it.

## How it works

Exactly-once *delivery* is impossible: a worker can always crash after doing the
work but before reporting it. So the queue combines:

- **at-least-once execution:** leases expire and tasks are redelivered, so
  nothing is lost;
- **at-most-once side effects:** each effect is stored under the task's
  idempotency key, so a retry can't repeat it.

```
worker ─┐
worker ─┼── HTTP ──► broker ──► write-ahead log
worker ─┘   │
            └──────► effects sink (apply-once by key)
```

| Failure | Defense |
|---|---|
| Producer's enqueue response is lost | Enqueue idempotency keys |
| Worker dies holding a task | Lease expires, task is redelivered |
| **Worker dies after the side effect, before the ack** | Sink sees the key and absorbs the retry |
| A paused worker wakes up late | Fencing tokens reject its stale ack |
| Broker crashes mid-write | fsync'd, checksummed log; torn tail truncated |
| A task always fails | Exponential backoff, then the dead-letter queue |

## Run it

Everything runs in Docker; Go isn't needed locally.

```sh
docker compose run --rm --build chaos    # chaos run, prints a JSON report
docker compose run --rm --build bench    # benchmark at 1, 4 and 16 workers
./scripts/test.sh                        # all tests, with the race detector
```

Or run the pieces yourself:

```sh
go run ./cmd/broker -addr :8080 -data data/queue.log
go run ./cmd/sink   -addr :8081 -data data/sink.log
go run ./cmd/worker -broker http://localhost:8080 -sink http://localhost:8081
```

## Chaos testing

The harness starts a broker, a sink and workers, then repeatedly:

- kills workers at exact points, including **between the side effect and the ack**;
- kills workers at random moments;
- freezes workers past their lease, so they wake up as zombies;
- kills and restarts the broker.

A verifier then checks 8 invariants, chiefly that **every task has exactly one
side effect** and ends either done or dead-lettered. Typical run: 500 tasks,
~60 kills, 0 violations. Deliberately broken versions of the code are caught.

Signals only ever go to PIDs the harness started (never by name), inside a
container with no network and no capabilities.

## Benchmarks

MacBook Air, Docker Desktop, 4 CPUs. Every task is fully durable (4 fsyncs).

| work per task | 1 worker | 4 workers | 16 workers | p50 latency |
|--:|--:|--:|--:|--:|
| none | 657/s | 627/s | 445/s | ~2.5ms |
| 10ms | 67/s | 312/s | 406/s | ~14ms |

Throughput tops out around 400–650 tasks/s because the broker fsyncs one
record at a time. Group commit (one fsync per batch) is the next step.

## Layout

```
cmd/           broker, sink, worker, chaos and bench programs
queue/         the queue: state machine, disk and memory backends, retries
internal/wal/  checksummed write-ahead log
sink/          apply-once effects store
worker/        claim / run / ack loop with lease renewal
broker/        HTTP server and client
chaos/         exact-PID process supervisor and invariant verifier
e2e/           multi-process tests
```
