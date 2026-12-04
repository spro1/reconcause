# reconcause

[![CI](https://github.com/spro1/reconcause/actions/workflows/ci.yml/badge.svg)](https://github.com/spro1/reconcause/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/spro1/reconcause.svg)](https://pkg.go.dev/github.com/spro1/reconcause)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

**English** | [한국어](README.ko.md)

Tells a [controller-runtime](https://github.com/kubernetes-sigs/controller-runtime) Reconciler **why it was called**: which object, which event, which part changed, who changed it, and whether it was the controller's own write echoing back. All of that shows up in logs, Prometheus metrics and test assertions, and you don't change your Reconcile code.

```
reconcile causes  count=2 self=2 causes=[
  "ConfigMap/web-child Create by=my-operator self=true (reconcileID 1254…)",
  "Deployment/web Update status by=my-operator self=true (reconcileID 1254…)"]
reconcile loop detected: each reconcile was triggered only by the previous one's writes
```

Causes are for observation only. Do not branch reconcile logic on them: reconcile must stay level-triggered.

How it works inside: [docs/architecture.md](docs/architecture.md).

## Install

```sh
go get github.com/spro1/reconcause
```

OpenTelemetry tracing is a separate module: `go get github.com/spro1/reconcause/otel`.

## Usage

```go
tr := reconcause.New(reconcause.Options{
    Controller: "widget",
    Scheme:     mgr.GetScheme(),
    RESTMapper: mgr.GetRESTMapper(), // needed by Owns
})

err := ctrl.NewControllerManagedBy(mgr).
    Named("widget").
    For(&appv1.Widget{}, tr.For( /* your predicates */ )).
    Owns(&appsv1.Deployment{}, tr.Owns(&appv1.Widget{})).
    Watches(&corev1.ConfigMap{}, tr.Handler(handler.EnqueueRequestsFromMapFunc(mapConfigMap))).
    Complete(tr.Reconciler(&WidgetReconciler{
        Client: tr.Client(mgr.GetClient()), // optional: exact self-trigger detection
    }))
```

- Pass your own predicates to `tr.For(...)` / `tr.Owns(...)`, not in a separate `WithPredicates`, because the builder keeps only the last one.
- Inside Reconcile, `reconcause.From(ctx)` returns the causes.
- Per-reconcile logs are at `V(1)`. Loop warnings are at `V(0)`.
- To try it on a real cluster without deploying anything, run [examples/demo](examples/demo).

## Causes

| Kind | Meaning |
|---|---|
| `Event` | Create / Update / Delete / Generic. Updates carry `Changed`: spec, status, labels, annotations, finalizers, ownerRefs, deleting |
| `InitialList` | object existed when the watch started (manager restart) |
| `Resync` | informer resync; nothing changed |
| `RequeueAfter`, `Requeue`, `ErrorRetry` | the previous Reconcile's result |
| `Unknown` | enqueued by something not tracked (channel source, untracked watch) |

`Self` is true when the event's resourceVersion matches a write made through `tr.Client` inside a Reconcile. Only writes that provably produced that resourceVersion count: `Create`, and `Update`/`Patch` of an object that carries a resourceVersion. A write without one (server-side apply, unconditional update) cannot be told apart from a no-op, so it is not recorded. For those, and when not using the client wrapper, set `Options.FieldManager`: a change made only by that manager is marked `Self` with `SelfGuess`.

A **loop** is a chain of reconciles where each one was triggered only by the previous one's writes. A single status-write echo is normal and does not count. Two echoes of one run's writes are not a loop either. A run that also has another cause (for example a status update by another controller coalesced into it) ends the chain, and counting starts again at the next self-only run.

## Metrics

Registered in `metrics.Registry`. Object names are never used as labels.

| Metric | Labels |
|---|---|
| `reconcause_causes_total` | controller, kind, source_kind, event, changed |
| `reconcause_self_triggered_total` | controller |
| `reconcause_coalesced_events` (histogram) | controller |
| `reconcause_loops_detected_total` | controller |
| `reconcause_dropped_total` | controller, reason |

## Tests

```go
rec := reconcausetest.NewRecorder(tr) // before mgr.Start
// ... create or change objects ...
rec.EventuallySettled(t, key, 5*time.Second)
rec.ExpectReconciles(t, key, reconcausetest.AtMost(2))
rec.ExpectNoSelfLoop(t, key)
```

Set `rec.IgnoreRetries = true` to leave conflict retries (runs caused only by `ErrorRetry`, `Requeue` or `Unknown`) out of `ExpectReconciles`.

## Limits

- `Managers` comes from `metadata.managedFields` timestamps, which have 1-second resolution. A second write by the same manager within the same second is not attributed. This is common during Deployment rollouts. Caches using `TransformStripManagedFields` get no managers.
- Objects without `metadata.generation` (e.g. ConfigMap) leave `Changed` empty for data changes: spec and status can't be told apart cheaply.
- A no-op `Patch` without optimistic lock on a stale object returns the current resourceVersion, which may be another writer's. The match is then rejected when that event's field managers do not include this controller's. The controller's manager name comes from `client.FieldOwner` on the write, `Options.FieldManager`, or the controller's own `Create` responses. The check cannot help when that name is unknown, or when the other write shows no managedFields change (a repeat within the same second). `client.MergeFromWithOptimisticLock` avoids the case entirely.
- Handlers that enqueue with `AddAfter` record the cause immediately; a run before the delay consumes it and the delayed run shows `Unknown`.
- `Apply` (server-side apply configurations) and `Delete` through `tr.Client` are not recorded: their echoes are not `Self` unless the `FieldManager` guess catches them. The wrapped client does not implement `client.WithWatch`.
- Without `tr.Client`, loop detection chains each guessed self-triggered run to the previous run of the same key.
- An event recorded while its key is already being picked up by a worker can land in that run, and the extra run it causes then shows as `Unknown`.
- Recorded causes expire TTL after the key's last Reconcile (an error retry or `Requeue`, whose delay is unknown, gets one more TTL), so standby replicas (`EnableWarmup`) or keys never reconciled do not grow memory beyond one TTL of events.
- With the priority queue (the default since v0.23), an event arriving while a requeue is pending merges with it, so the requeue is not listed. With the legacy queue the requeue (`RequeueAfter`, error retry, `Requeue`) runs separately later and shows as `Unknown`.
- `Owns` follows the controller owner reference only. With `builder.MatchEveryOwner`, use `Watches(obj, tr.Handler(handler.EnqueueRequestForOwner(...)))`.
- Memory is bounded: 16 causes per key, 100k keys, 10 min TTL, 4096 remembered writes (all configurable). `Options.Disabled` turns every wrapper into a pass-through.

Tested with controller-runtime v0.22 – v0.25. The library compiles from v0.21.

## Tracing

The `github.com/spro1/reconcause/otel` module (separate `go.mod`, so the main module has no OpenTelemetry dependency) starts a `reconcile` span with one event per cause:

```go
import reconcauseotel "github.com/spro1/reconcause/otel"

Complete(tr.Reconciler(reconcauseotel.Reconciler(r, nil))) // nil = global TracerProvider
```

## Compared with whyreconcile

[whyreconcile](https://github.com/arsenalzp/whyreconcile) solves the same basic problem. As of its 2026-08 code:

| | whyreconcile | reconcause |
|---|---|---|
| Event, changed fields, requeue/error causes | yes | yes |
| `Requeue`, resync, initial list as distinct causes | no | yes |
| Who changed it (field managers) | no | yes |
| Self-triggered detection and loop warnings | no | yes |
| Prometheus metrics, OpenTelemetry spans | no | yes |
| Test assertions (`reconcausetest`) | no | yes |
| Memory limits and TTL | no | yes |
| Keeps priority-queue priorities in `Watches` | no (wrapper hides `AddWithOpts`) | yes |

## License

Apache License 2.0. See [LICENSE](LICENSE).
