package reconcause

import (
	"context"
	"time"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
)

// Handler wraps a handler passed to builder.Watches. Every request the inner handler
// enqueues is recorded with the event's cause, so mapping functions are not re-run.
func (t *TypedTracker[R]) Handler(h handler.TypedEventHandler[client.Object, R]) handler.TypedEventHandler[client.Object, R] {
	if t.opts.Disabled {
		return h
	}
	return &watchHandler[R]{t: t, inner: h}
}

type watchHandler[R comparable] struct {
	t     *TypedTracker[R]
	inner handler.TypedEventHandler[client.Object, R]
}

type queue[R comparable] = workqueue.TypedRateLimitingInterface[R]

func (w *watchHandler[R]) Create(ctx context.Context, e event.TypedCreateEvent[client.Object], q queue[R]) {
	w.inner.Create(ctx, e, w.wrap(q, w.t.cause(EventCreate, nil, e.Object, e.IsInInitialList)))
}

func (w *watchHandler[R]) Update(ctx context.Context, e event.TypedUpdateEvent[client.Object], q queue[R]) {
	w.inner.Update(ctx, e, w.wrap(q, w.t.cause(EventUpdate, e.ObjectOld, e.ObjectNew, false)))
}

func (w *watchHandler[R]) Delete(ctx context.Context, e event.TypedDeleteEvent[client.Object], q queue[R]) {
	w.inner.Delete(ctx, e, w.wrap(q, w.t.cause(EventDelete, nil, e.Object, false)))
}

func (w *watchHandler[R]) Generic(ctx context.Context, e event.TypedGenericEvent[client.Object], q queue[R]) {
	w.inner.Generic(ctx, e, w.wrap(q, w.t.cause(EventGeneric, nil, e.Object, false)))
}

// wrap keeps the PriorityQueue interface when the real queue has it: handlers type-assert
// it to set priorities and silently fall back to plain Add if the assertion fails.
func (w *watchHandler[R]) wrap(q queue[R], c Cause) queue[R] {
	rec := func(items ...R) {
		for _, r := range items {
			w.t.store.add(r, c) // before the real Add, so a worker never sees the request first
		}
	}
	if pq, ok := q.(priorityqueue.PriorityQueue[R]); ok {
		return &recordingPQ[R]{recordingQueue[R]{pq, rec}, pq}
	}
	return &recordingQueue[R]{q, rec}
}

type recordingQueue[R comparable] struct {
	queue[R]
	rec func(...R)
}

func (q *recordingQueue[R]) Add(r R) { q.rec(r); q.queue.Add(r) }

// shortcut: AddAfter records now, so a run before the delay consumes the cause and the delayed
// run shows Unknown; record it as pending with a due time if handlers using AddAfter matter.
func (q *recordingQueue[R]) AddAfter(r R, d time.Duration) { q.rec(r); q.queue.AddAfter(r, d) }
func (q *recordingQueue[R]) AddRateLimited(r R)            { q.rec(r); q.queue.AddRateLimited(r) }

type recordingPQ[R comparable] struct {
	recordingQueue[R]
	pq priorityqueue.PriorityQueue[R]
}

func (q *recordingPQ[R]) AddWithOpts(o priorityqueue.AddOpts, items ...R) {
	q.rec(items...)
	q.pq.AddWithOpts(o, items...)
}

func (q *recordingPQ[R]) GetWithPriority() (R, int, bool) { return q.pq.GetWithPriority() }
