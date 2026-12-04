# txncoord

**A distributed transaction coordinator in Go.**

txncoord runs multi-step operations across independent participants and guarantees that every step either completes or is compensated — even when participants crash, time out, or answer after the coordinator has already given up on them.

The rule everything else is built on:

> A timeout is evidence of silence, not evidence of absence.

> **Status:** early development. The durable event log, transaction model, lease manager, idempotency table, failure detector, participant HTTP boundary, and saga driver are implemented and tested. The coordinator binaries and replicated log are the next milestones.

---

## The problem

Coordinating work across services looks simple until the network misbehaves. The naive plan — "call A, call B, and if B fails, call undo on A" — has a hole: when a call times out, you do not know whether the remote side applied the change. Retrying can apply it twice. Skipping the retry can leave the system half-done. Marking it failed can leave a real effect that nobody will ever compensate.

txncoord treats that uncertainty as a first-class state instead of collapsing it into an error. Every decision is written to a durable log before it is acted on, every retry carries a deterministic idempotency key, and every lease carries a fencing token. The result is a coordinator that can crash at any point, replay its log, and continue without double-applying work.

## Unavailable is not failed

These are different claims, and only one of them is safe to act on:

- **Unavailable** is a property of the *channel*: the participant cannot be reached right now — a timeout, a partition, a paused process, a crashed node. It says nothing about whether the request was executed.
- **Failed** is a property of the *operation*: the participant definitively did not perform the action. Only an explicit rejection proves this.

| Observation | What it proves | Correct decision |
|---|---|---|
| Success response | The action happened | `DONE` |
| Explicit rejection (e.g. "insufficient stock") | The action did not happen | `FAILED` → compensate |
| Timeout, connection reset, crash mid-request | **Unknown** | `UNCERTAIN` |
| Participant declared `DEAD` | Still unknown for in-flight work | `UNCERTAIN` until resolved |
| Coordinator crashed with a step `IN_FLIGHT` | **Unknown** | `UNCERTAIN` on replay |

Two consequences follow:

1. **"Dead" does not mean "did nothing."** A participant can apply an action and die before sending the reply. Liveness detection tells you who to route around; it never tells you what an in-flight request did.
2. **`UNCERTAIN` is resolved, not guessed.** The coordinator either retries with the same idempotency key (the participant deduplicates and replays its stored answer), asks the participant what happened, or compensates knowing the effect may or may not exist. Each of those paths is safe; assuming failure is not.

## Design principles

1. **Persist intent before acting.** A step is logged as `IN_FLIGHT` before its request leaves the coordinator, so a crash leaves evidence, not a mystery.
2. **Replay, don't guess.** State is a pure fold over the event log. `Apply` never reads the clock or the network; timestamps travel inside events. A corrupt or invalid log stops startup rather than being silently "repaired."
3. **At-most-once effects, not at-most-once requests.** Retries are expected. Idempotency keys make repeated deliveries return the original answer.
4. **Fence, don't trust.** A lease alone is unsafe: a paused holder can wake up after expiry and still write. Monotonic fencing tokens let participants reject stale holders.
5. **Uncertainty is a state.** `UNCERTAIN` is explicit in the model and drives recovery.
6. **Compensate, don't roll back.** Completed work is undone by explicit, idempotent compensating actions — a saga — not by pretending it never ran.
7. **One writer per resource.** Steps acquire leases over the keys they touch; keys are normalized and sorted before acquisition to avoid deadlock.

## Architecture

```
   client
     │  HTTP
     ▼
┌───────────────────────── coordinator ─────────────────────────┐
│  API ──▶ saga.Coordinator (forward + compensation)            │
│               │                                               │
│               ├── store ──▶ WAL  (durable decisions)          │
│               │              └──▶ raft (replicate the log)    │
│               ├── lock.Manager  (leases + fencing tokens)     │
│               └── detector      (alive / suspect / dead)      │
└───────────────────────────────┬───────────────────────────────┘
                                │ HTTP: action / compensate / inquire
              ┌─────────────────┼─────────────────┐
              ▼                 ▼                 ▼
       participant A     participant B     participant C
       server            server            server
       fence.Fence       fence.Fence       fence.Fence
       idempotency.Table idempotency.Table idempotency.Table
```

The coordinator's only source of truth is its log. In-memory transaction state is a cache of what replaying the log produces. Participants keep their own idempotency log, so they can answer a retry after their own restart.

## How a transaction runs

1. **Create.** The transaction is validated and `TXN_CREATED` is appended.
2. **Acquire.** For each step, the coordinator acquires a lease over the step's `LockKeys` and receives a fencing token.
3. **Dispatch.** `STEP_DISPATCHED` is appended *before* the request is sent, then the action is sent with its key (`txnID/step/action`) and token.
4. **Classify the outcome.** Success → `STEP_SUCCEEDED`. Explicit refusal → `STEP_FAILED`. Timeout or crash → `STEP_UNCERTAIN`. Never `FAILED` from silence.
5. **Resolve uncertainty.** Retry with the same key, inquire, or compensate. The participant's table guarantees the action is applied at most once.
6. **Complete.** All steps `DONE` → `TXN_COMPLETED`; leases are released.
7. **Compensate.** On failure, `TXN_COMPENSATING` is appended and completed steps are undone in reverse order, each with its own key (`txnID/step/compensate`). Repeated undo failures end in `STUCK`, which requires an operator — never a silent give-up.
8. **Recover.** After a restart, replay turns every `IN_FLIGHT` step into `UNCERTAIN` and the coordinator resumes from the log.

### Lifecycle

```
PENDING ──start──▶ RUNNING ──all steps done──▶ COMPLETED
                     │
                     └──step failed──▶ COMPENSATING ──all undone──▶ COMPENSATED
                                             │
                                             └──undo keeps failing──▶ STUCK
```

```
PENDING ─▶ IN_FLIGHT ─▶ DONE ─▶ COMPENSATING ─▶ COMPENSATED
              │  │                    └────────▶ STUCK
              │  └──▶ FAILED
              └──▶ UNCERTAIN ──(retry / inquire)──▶ DONE | FAILED
```

### Why retries are safe

The participant's idempotency table commits a record to its own WAL *before* applying the effect, then applies it. A crash between those two steps replays the record at startup. A retry for a key that already has a record returns the stored answer without touching state. A key that was fenced off before it ever ran gets a tombstone, so a late retry cannot sneak the action in afterward.

### Participant protocol

Participants speak JSON over HTTP. The contract is deliberately small.

| Endpoint | Purpose |
|---|---|
| `POST /v1/action` | Run an action at most once per key |
| `POST /v1/compensate` | Undo an action at most once per compensation key |
| `GET /v1/records?key=…` | Report what happened to a key |

Every mutating request carries the action key, the fencing token, and the lock keys it touches. The handler checks the fence **first** — a stale holder is rejected with `409` before it can reach the idempotency table — then executes against the table.

The client maps every outcome to one of three cases:

| Result | Meaning |
|---|---|
| `200` with `OK:true` | Applied (or replayed from the stored answer) |
| `200` with `OK:false` / `4xx` | Definitively did not run; safe to compensate |
| `409` | Fenced off; definitely did not run, but the caller lost the lease and must stop driving |
| `5xx`, timeout, transport error | **Unknown** — may have applied; treat as `UNCERTAIN` |

### Driver ownership and recovery

Two coordinators must never drive the same transaction. Before touching a step, a driver acquires an internal lease on the transaction itself, so a second driver gets `ErrBusy` instead of racing. Step leases are acquired on top of that and held until the transaction is terminal, which keeps a resource fenced for its later compensation.

When an outcome cannot be determined, the driver tries inquiry first, then a same-key retry, up to a bounded number of attempts. If it still cannot tell, it aborts rather than guesses: compensation either undoes a real effect or tombstones a key that never ran. A compensation that is refused or keeps timing out ends in `STUCK`; that is a page for a human, not a silent give-up.

Recovery is not a separate algorithm. `Recover` replays the log and runs the normal loop: every `IN_FLIGHT` step is first recorded as `UNCERTAIN`, then resolved by inquiry or a same-key retry. A transaction whose driver lease is still held by a live coordinator is skipped.

### Why leases alone are not enough

Suppose a coordinator holds a lease, stalls (GC pause, VM freeze), and wakes after the lease expired. A new holder has already taken over. Without fencing, the stale holder's write is accepted. With fencing, the participant remembers the highest token it has seen and rejects anything lower — the stale write cannot land.

## Packages

| Package | Responsibility | Status |
|---|---|---|
| `internal/txn` | Transaction and step states, transition rules, events, deterministic `Apply`, idempotency keys | Implemented |
| `internal/wal` | Append-only, CRC-32C checksummed, fsynced record log with torn-tail recovery | Implemented |
| `internal/store` | Durable decision store: validate → append → apply, and replay on open | Implemented |
| `internal/lock` | Leased locks, monotonic fencing tokens, participant-side `Fence` | Implemented |
| `internal/detector` | Silence-based failure detector plus active prober | Implemented |
| `internal/idempotency` | Participant-side dedup, stored answers, compensation records, tombstones | Implemented |
| `internal/participant` | HTTP client and server that wrap `Fence` and `idempotency.Table` | Implemented |
| `internal/saga` | Forward execution, compensation, and crash recovery drivers | Implemented |
| `internal/raft` | Replicated decision log: elections, replication, transport | Planned |
| `cmd/coordinator` | Coordinator node binary | Planned |
| `cmd/participant` | Demo participant binary | Planned |

No external dependencies so far — standard library only.

## Project layout

```
txncoord/
├── go.mod
├── README.md
├── cmd/
│   ├── coordinator/main.go     # runs a coordinator node
│   └── participant/main.go     # a demo participant to test against
└── internal/
    ├── txn/
    │   ├── types.go            # Transaction, Step, states, transition rules
    │   ├── events.go           # event types + Apply() to rebuild state
    │   └── *_test.go
    ├── wal/
    │   ├── wal.go              # append-only, checksummed, fsynced log
    │   └── *_test.go
    ├── store/
    │   ├── store.go            # durable decision store (WAL + in-memory state)
    │   └── *_test.go
    ├── lock/
    │   ├── manager.go          # leased locks with fencing tokens
    │   ├── fence.go            # participant-side token check
    │   └── *_test.go
    ├── detector/
    │   ├── detector.go         # heartbeat failure detector (alive/suspect/dead)
    │   ├── prober.go           # active probing on a timer
    │   └── *_test.go
    ├── idempotency/
    │   ├── table.go            # participant-side dedup + tombstones
    │   └── *_test.go
    ├── participant/
    │   ├── client.go           # Client interface + HTTP implementation
    │   └── server.go           # participant HTTP handler
    ├── saga/
    │   ├── coordinator.go      # forward execution
    │   ├── compensator.go      # reverse execution
    │   └── recovery.go         # resolving "uncertain" steps after crashes
    └── raft/
        ├── log.go              # replicated log
        ├── node.go             # elections + replication
        └── transport.go        # RPC between coordinator replicas
```

## Getting started

Requires Go 1.27 or newer.

```sh
git clone git@github.com:tobibamidele/txncoord.git
cd txncoord
go test ./...
go vet ./...
```

Run the tests with the race detector — this project is about concurrency, so that is the default way it should be exercised:

```sh
go test -race ./...
```

## Testing approach

- **Unit tests** are table-driven and colocated with each package.
- **Time is injected.** The lock manager and detector take a `Clock`, so lease expiry and heartbeat thresholds are tested without sleeping.
- **Crash boundaries are tested directly.** The WAL suite covers torn tails; the store suite covers replay and rejecting an invalid log; the idempotency suite covers duplicate delivery and restart.
- **End-to-end chaos tests are planned**: kill a participant at every step boundary, duplicate and delay requests, partition and heal the network, restart the coordinator mid-step, and drive compensation into `STUCK`.

## Roadmap

1. Coordinator and participant binaries, with an end-to-end demo.
2. Raft-replicated decision log so coordinator replicas agree on the same history.
3. Chaos/E2E suite and benchmarks.

## References

- Garcia-Molina & Salem, *Sagas* (SIGMOD 1987)
- Kleppmann, *Designing Data-Intensive Applications*, ch. 8–9
- Kleppmann, [*How to do distributed locking*](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html)
- Ongaro & Ousterhout, *In Search of an Understandable Consensus Algorithm* (Raft, USENIX ATC 2014)
