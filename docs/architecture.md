# Architecture

**English** | [한국어](architecture.ko.md)

This document explains how reconcause works inside: where it captures causes, how a cause travels to the Reconcile that consumes it, and why each design choice was made. For usage see the [README](../README.md).

## 1. The problem in one picture

controller-runtime hands a Reconciler only a `reconcile.Request` (namespace and name). The event that enqueued it is deliberately dropped, and several events for the same key are merged in the workqueue. reconcause records each cause **beside** the queue, keyed by the same request, and hands the collected list to the Reconcile that drains the key.

```mermaid
flowchart LR
    subgraph informers["Informer goroutines"]
        E[Watch event]
    end
    subgraph capture["Capture (informer goroutine)"]
        P["recording predicate<br/>For / Owns"]
        H["watchHandler + recording queue<br/>Watches"]
    end
    S[("store<br/>per-key causes, pending requeue,<br/>self-trigger chain")]
    Q[[workqueue<br/>priority queue]]
    subgraph worker["Worker goroutine"]
        W["Reconciler wrapper<br/>begin / finish"]
        U[Your Reconciler]
    end
    C["client wrapper"] --> SW[("selfWrites<br/>(uid, rv) → reconcileID")]

    E --> P --> S
    P -.->|builder's handler| Q
    E --> H --> S
    H --> Q
    Q --> W
    S <--> W
    SW --> W
    W --> U
    U --> C
    W --> O["logs · metrics · From(ctx)<br/>Subscribe → reconcausetest, otel"]
```

## 2. Components

| File | Component | Runs on | Role |
|---|---|---|---|
| `cause.go` | `Cause`, `Kind`, `ChangeSet`, `From` | – | Data model. `ChangeSet` is a bitmask so the `changed` metric label has a bounded set of values |
| `classify.go` | `classify` | informer | Pure function: one event → one `Cause`. Shallow comparisons only |
| `predicate.go` | `Tracker.For`, `Tracker.Owns` | informer | A predicate that records and always returns true, appended after the user's predicates |
| `handler.go` | `TypedTracker.Handler` | informer | Wraps a `Watches` handler and hands it a queue that records every request actually added |
| `store.go` | `store` | both | Bounded map of request → entry. One mutex, no goroutines |
| `tracker.go` | `TypedTracker.Reconciler`, `Options`, `Record` | worker | Drains causes, resolves self-triggers, reports, records the next cause from the result |
| `client.go` | `TypedTracker.Client`, `selfWrites` | worker | Remembers writes made inside a Reconcile |
| `metrics.go` | Prometheus collectors | worker | Registered in controller-runtime's `metrics.Registry` |
| `reconcausetest/` | `Recorder` | test | Subscribes to `Record`s and asserts counts and loops |
| `otel/` | `otel.Reconciler` | worker | Separate module: one span per Reconcile, one event per cause |

`TypedTracker[R]` works for any request type (`reconcile.TypedReconciler[R]`, e.g. multi-cluster). `Tracker` is the `reconcile.Request` specialization; only it has `For` and `Owns`, because those must derive the request from the object.

## 3. Life of a cause

```mermaid
sequenceDiagram
    participant I as Informer
    participant R as recording predicate / handler
    participant S as store
    participant Q as workqueue
    participant W as Reconciler wrapper
    participant U as your Reconciler
    participant C as client wrapper

    I->>R: Update(old, new)
    R->>R: classify → Cause{Event, Changed, Managers, uid, rv}
    R->>S: add(key, cause)
    R->>Q: Add(key)   (after the store, never before)
    Q->>W: Reconcile(key)
    W->>S: take(key) → causes (+ pending requeue)
    W->>W: resolveSelf: (uid, rv) in selfWrites?
    W->>S: selfDepth(key, reconcileID, causes)
    W->>W: report: log V(1), metrics, loop warning
    W->>U: Reconcile(ctx with causes)
    U->>C: Status().Update(obj)
    C->>C: rv changed → selfWrites[(uid, rv)] = reconcileID
    U-->>W: Result / error / panic
    W->>S: setPending(next cause, due)
    W->>W: notify subscribers (Record)
```

### 3.1 Capture points

| Builder call | Capture | Why |
|---|---|---|
| `For(obj, tr.For(...))` | recording predicate, key = the object | The builder creates the handler internally, so it cannot be wrapped |
| `Owns(obj, tr.Owns(owner, ...))` | recording predicate, key = controller owner (old and new) | Same reason. The key mirrors `handler.EnqueueRequestForOwner`, including an empty namespace for cluster-scoped owners (resolved through `Options.RESTMapper`) |
| `Watches(obj, tr.Handler(h))` | handler wrapper + recording queue | Records exactly the requests `h` adds, so map functions are not re-run |

The builder puts global predicates first and the per-watch ones after, and stops at the first `false`. The recording predicate is appended last, so it only sees events that will be enqueued.

### 3.2 Record before enqueue

Every capture path writes to the store **before** the request reaches the queue. In the other order, a worker could take the key between `Add` and the store write and see no cause. Causes that arrive while a Reconcile is running stay in the store and belong to the next run.

### 3.3 Keeping the priority queue

controller-runtime (v0.23+) uses a priority queue by default, and its handlers type-assert the queue to `priorityqueue.PriorityQueue` to lower the priority of initial-list and resync events. If the assertion fails they silently fall back to plain `Add`. The handler wrapper therefore returns `recordingPQ` (which implements `AddWithOpts` and `GetWithPriority`) when the real queue is a priority queue, and `recordingQueue` otherwise.

## 4. Classification

`classify` applies these rules in order (the table in `classify_test.go` covers each line):

1. Create with `IsInInitialList` → `InitialList`
2. Update with equal resourceVersions → `Resync`
3. Other Update → `Event` with `Changed` bits: `spec` (generation changed), `labels`, `annotations`, `finalizers`, `ownerRefs`, `deleting` (deletionTimestamp appeared). No bit set and `generation > 0` → `status`. No generation → empty (cannot tell).
4. Create, Delete, Generic → `Event`

`Managers` lists managedFields entries that are new or have a new timestamp; `FieldsV1` is not compared. GVKs are resolved through the scheme once per Go type and cached in a `sync.Map`.

## 5. Self-trigger detection

The client wrapper records `(uid, resourceVersion) → reconcileID` after a successful `Create`, `Update`, `Patch` (also through `Status()` and `SubResource()`), but only when the write provably produced that resourceVersion. A no-op write returns the current resourceVersion, which belongs to whoever wrote last; recording it would mark their event as ours. So:

| Write | Recorded when |
|---|---|
| `Create` | always (on success) |
| `Update` / `Patch` of an object with a resourceVersion | the returned resourceVersion differs from the one sent |
| `Update` / `Patch` without a resourceVersion (server-side apply, unconditional update) | never: a no-op cannot be told apart, so `FieldManager` covers these |

`Update` with a resourceVersion is safe because the API server rejects it unless the object is still at that version. A plain `MergeFrom` patch is not locked: if the cached object was stale and the patch was a no-op, another writer's resourceVersion comes back and is recorded.

The match is therefore checked against the event's field managers when the Reconcile resolves it. The other writer's event names its own manager. If the event lists managers and this controller's is not among them, it is not ours. The controller's manager name comes from, in order:

1. `client.FieldOwner` on the write itself
2. `Options.FieldManager`
3. the single manager on a `Create` response, which is the name the API server gives this client by default

When the name is unknown, or the event lists no managers (managedFields times have 1-second resolution, so a repeat write within the same second shows no change), the match is trusted. `MergeFromWithOptimisticLock` avoids the case entirely. The envtest scenario `stale no-op patch is not self` reproduces this race against a real API server.

Matching happens when the Reconcile **starts**, not when the event arrives: the watch event can reach the informer before the write call that caused it returns.

Without the client wrapper, `Options.FieldManager` gives a guess: a change whose only manager is that name is marked `Self` with `SelfGuess`.

`selfWrites` is a fixed-size ring (default 4096) plus a map; the oldest write is evicted first.

## 6. Loop detection

Counting "self-only runs in a row" is wrong: one run that creates a child and updates status produces two echoes, which may run separately. reconcause uses **chain depth** instead.

```mermaid
flowchart LR
    A["run A<br/>user edit<br/>depth 0"] -->|writes status| B["run B<br/>self<br/>depth 1"]
    A -->|creates child| B2["run B'<br/>self<br/>depth 1"]
    B -->|writes again| C["run C<br/>self<br/>depth 2"]
    C -->|writes again| D["run D<br/>self<br/>depth 3 = LoopThreshold<br/>(3 here, default 5) → warn"]
```

- A run whose causes are all `Self` gets depth = 1 + the deepest run that made those writes (looked up by `SelfReconcileID` in the last 8 runs of the key). Guessed causes have no writer ID and chain to the previous run of the key.
- Any non-self cause resets the depth to 0.
- A chain older than `LoopWindow` (1 min) starts over, so slow periodic writes are not loops.
- When depth reaches `LoopThreshold` (default 5, minimum 2) the tracker logs a warning, increments `reconcause_loops_detected_total` and, if `Options.Recorder` is set, emits a Warning Event on the reconciled object.

`reconcausetest.ExpectNoSelfLoop` fails on any run with `SelfDepth >= 2`.

## 7. Requeue causes

After the user's Reconcile returns, the wrapper stores one **pending** cause for the key:

| Result | Pending cause | Due |
|---|---|---|
| non-terminal error, or panic | `ErrorRetry` | unknown (rate limiter) |
| `RequeueAfter: d` | `RequeueAfter` | now + d |
| `Requeue: true` | `Requeue` | unknown |
| `TerminalError`, or nothing | none | – |

The priority queue keeps one item per key and uses the earliest ready time, so an event arriving during a `RequeueAfter` wait merges with it. The next Reconcile therefore always consumes the pending cause, and lists it only when it is due or when nothing else explains the run. The deferred bookkeeping also runs when the Reconcile panics; controller-runtime recovers the panic and retries rate-limited.

## 8. Memory bounds

| Bound | Default | On overflow |
|---|---|---|
| causes per key | 16 | oldest dropped, `dropped_total{reason="max_causes"}`, count shown in the log |
| queue wait | TTL | causes of a key still waiting in the queue after TTL are dropped, `dropped_total{reason="ttl"}`; keep TTL above the worst queue wait |
| keys | 100,000 | new key not recorded, `dropped_total{reason="max_keys"}` |
| TTL | 10 min after the key's last Reconcile; a pending requeue keeps it until its due time, or one more TTL when the delay is unknown (error retry, `Requeue`) | entry deleted |
| remembered writes | 4096 | oldest evicted |
| chain memory | 8 runs per key | oldest forgotten |

TTL is measured from the last Reconcile (or the pending requeue's due time), not from the last event. Keys nobody reconciles, such as on a standby replica with warmup, expire even while events keep arriving. Expiry runs inside store calls at most every TTL/2, so there is no background goroutine to stop.

## 9. Concurrency

- Predicates and handlers run on informer goroutines; the Reconciler wrapper and client wrapper run on workers.
- `store` and `selfWrites` each use one mutex. Critical sections are map lookups and small slice operations.
- The GVK cache is a `sync.Map`. Subscribers are copied under a mutex before being called.
- The context holds a shallow copy of the causes, so a Reconciler cannot reorder or replace what subscribers see. Treat `Managers` as read-only: its slices are shared.
- Everything is tested with `-race`, including a concurrent store test.

## 10. Performance

Informer goroutines are shared by every controller in the manager, so the capture path must stay cheap. Measured on Apple silicon with Go 1.27 (`go test -bench .`):

| Path | Time | Allocations |
|---|---|---|
| `classify` (status update) | ~85 ns | 0 |
| `store.add` | ~20 ns | 0 |
| full `For` predicate, Update event | ~200 ns | 1 |

The per-reconcile log line is built only when `V(1)` is enabled. `Options.Disabled` makes every wrapper return its argument unchanged.

## 11. Testing and compatibility

| Layer | How |
|---|---|
| Classification | table test, one row per rule |
| Store | limits, TTL, pending requeue rules, chain depth, concurrency under `-race` |
| Wrappers | priority preserved through `Watches`, record-before-enqueue, owner keys (namespaced and cluster-scoped), panic path, no-op writes, subresource writes |
| Integration | envtest with a real API server: create, spec change, child change, `Watches`, `RequeueAfter`, self loop, stale no-op patch, restart (initial list) |
| OTel | span per Reconcile with cause events, via `tracetest` |

CI runs the whole suite against controller-runtime v0.22, v0.23, v0.24 and v0.25. v0.22 defaults to the legacy queue, so that job also covers the non-priority queue path. Older releases lack `CreateEvent.IsInInitialList` (v0.20) or have an incompatible `AddOpts.Priority` type in tests (v0.21).

## 12. Known limits

See the README [Limits](../README.md#limits) section. The two that follow from the architecture:

- Handlers that call `AddAfter` record the cause at call time, so a run before the delay consumes it and the delayed run shows `Unknown`.
- Causes are matched to runs by key, not by queue item. If a worker picks up the key between the store write and `Add`, the event lands in that run and the extra run it causes shows as `Unknown`.
- With the legacy (non-priority) queue, a requeue (`RequeueAfter`, error retry, `Requeue`) that fires after an earlier event-driven run shows as `Unknown`. A queue wrapper that watches `AddWithOpts` would fix this; it was left out to avoid replacing the controller's queue.

Background and decisions: [reconcause-design.md](reconcause-design.md) (original design, Korean) and [reconcause-impl.md](reconcause-impl.md) (implementation design and review log, Korean).
