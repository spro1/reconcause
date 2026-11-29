package reconcause

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Options configures a Tracker. Controller and Scheme are required.
type Options struct {
	Controller string          // metric label; use the same name as builder.Named
	Scheme     *runtime.Scheme // mgr.GetScheme(); typed objects from the cache carry no GVK
	// RESTMapper is mgr.GetRESTMapper(). Required by Owns, to know whether the owner is cluster-scoped.
	RESTMapper meta.RESTMapper
	// FieldManager, when set, marks causes changed by this manager as self-triggered
	// (SelfGuess) if the write did not go through Client.
	FieldManager string
	// Disabled makes every wrapper return its argument unchanged.
	Disabled bool

	MaxCausesPerKey int           // default 16
	MaxKeys         int           // default 100000
	TTL             time.Duration // default 10m
	SelfWrites      int           // remembered writes for self detection, default 4096
	LoopThreshold   int           // chained self-triggered reconciles that count as a loop, default 5, minimum 2
	LoopWindow      time.Duration // default 1m
	// Recorder, when set, gets a Warning event on the object when a loop is detected.
	Recorder events.EventRecorder
}

// TypedTracker records why requests of type R are enqueued and reports it when they are reconciled.
type TypedTracker[R comparable] struct {
	opts  Options
	store *store[R]
	self  *selfWrites
	gvks  sync.Map // reflect.Type -> schema.GroupVersionKind

	mu   sync.Mutex
	subs []func(R, Record)
}

// Record is what a tracked Reconcile got, passed to Subscribe.
type Record struct {
	ReconcileID types.UID
	Causes      []Cause
	// SelfDepth is 0 unless every cause was this controller's own write; then it is how many
	// such runs are chained, each triggered by the previous one's writes. 2 or more means a run
	// triggered only by itself wrote again.
	SelfDepth int
}

// Tracker is the TypedTracker for reconcile.Request. Only it has For and Owns,
// which need to derive the request from the object.
type Tracker struct {
	*TypedTracker[reconcile.Request]
}

// New returns a Tracker. It panics when Controller or Scheme is missing.
func New(o Options) *Tracker { return &Tracker{NewTyped[reconcile.Request](o)} }

// NewTyped returns a tracker for controllers built on reconcile.TypedReconciler[R].
func NewTyped[R comparable](o Options) *TypedTracker[R] {
	if o.Controller == "" || o.Scheme == nil {
		panic("reconcause: Options.Controller and Options.Scheme are required")
	}
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&o.MaxCausesPerKey, 16)
	def(&o.MaxKeys, 100_000)
	def(&o.SelfWrites, 4096)
	def(&o.LoopThreshold, 5)
	o.LoopThreshold = max(o.LoopThreshold, 2) // depth 1 is a normal echo of one write
	if o.TTL <= 0 {
		o.TTL = 10 * time.Minute
	}
	if o.LoopWindow <= 0 {
		o.LoopWindow = time.Minute
	}
	t := &TypedTracker[R]{opts: o, self: newSelfWrites(o.SelfWrites, o.FieldManager)}
	t.store = newStore[R](o.MaxCausesPerKey, o.MaxKeys, o.TTL, func(reason string) {
		droppedTotal.WithLabelValues(o.Controller, reason).Inc()
	})
	return t
}

// Subscribe calls fn after every tracked Reconcile. Used by reconcausetest.
func (t *TypedTracker[R]) Subscribe(fn func(R, Record)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.subs = append(t.subs, fn)
}

func (t *TypedTracker[R]) cause(et EventType, old, obj client.Object, initial bool) Cause {
	c := classify(et, old, obj, initial)
	if obj != nil {
		c.Source = t.gvk(obj)
	}
	return c
}

func (t *TypedTracker[R]) gvk(obj client.Object) schema.GroupVersionKind {
	if g := obj.GetObjectKind().GroupVersionKind(); !g.Empty() {
		return g
	}
	typ := reflect.TypeOf(obj)
	if g, ok := t.gvks.Load(typ); ok {
		return g.(schema.GroupVersionKind)
	}
	g, err := apiutil.GVKForObject(obj, t.opts.Scheme)
	if err != nil {
		return schema.GroupVersionKind{}
	}
	t.gvks.Store(typ, g)
	return g
}

// Reconciler wraps r so that each call logs, counts and exposes its causes via From(ctx).
func (t *TypedTracker[R]) Reconciler(r reconcile.TypedReconciler[R]) reconcile.TypedReconciler[R] {
	if t.opts.Disabled {
		return r
	}
	return reconcile.TypedFunc[R](func(ctx context.Context, req R) (reconcile.Result, error) {
		rec := t.begin(ctx, req)
		// controller-runtime recovers a panic and retries rate-limited; record that too.
		res, err, finished := reconcile.Result{}, error(nil), false
		defer func() {
			if !finished {
				err = errors.New("panic")
			}
			t.finish(req, rec, res, err)
		}()
		res, err = r.Reconcile(context.WithValue(ctx, ctxKey{}, slices.Clone(rec.Causes)), req)
		finished = true
		return res, err
	})
}

// begin takes the recorded causes for req, resolves self-triggers and reports them.
func (t *TypedTracker[R]) begin(ctx context.Context, req R) Record {
	now := time.Now()
	causes, dropped := t.store.take(req, now)
	recorded := len(causes)
	selfOnly := recorded > 0
	for i := range causes {
		t.resolveSelf(&causes[i])
		selfOnly = selfOnly && causes[i].Self
	}
	if recorded == 0 {
		causes = []Cause{{Kind: KindUnknown, At: now}}
	}
	rec := Record{ReconcileID: controller.ReconcileIDFromContext(ctx), Causes: causes}
	rec.SelfDepth = t.store.selfDepth(req, rec.ReconcileID, causes, selfOnly, now, t.opts.LoopWindow)
	t.report(ctx, req, causes, recorded, dropped, selfOnly, rec.SelfDepth == t.opts.LoopThreshold)
	return rec
}

// finish records the cause the result will produce and notifies subscribers.
func (t *TypedTracker[R]) finish(req R, rec Record, res reconcile.Result, err error) {
	if next, due, ok := nextCause(res, err); ok {
		t.store.setPending(req, next, due)
	}
	t.mu.Lock()
	subs := t.subs
	t.mu.Unlock()
	for _, fn := range subs {
		fn(req, rec)
	}
}

func nextCause(res reconcile.Result, err error) (Cause, time.Time, bool) {
	now := time.Now()
	switch {
	case err != nil:
		if errors.Is(err, reconcile.TerminalError(nil)) {
			return Cause{}, time.Time{}, false
		}
		return Cause{Kind: KindErrorRetry, At: now}, time.Time{}, true
	case res.RequeueAfter > 0:
		return Cause{Kind: KindRequeueAfter, After: res.RequeueAfter, At: now}, now.Add(res.RequeueAfter), true
	//lint:ignore SA1019 deprecated but still honored by controller-runtime, so it still requeues
	case res.Requeue: //nolint:staticcheck
		return Cause{Kind: KindRequeue, At: now}, time.Time{}, true
	}
	return Cause{}, time.Time{}, false
}

// resolveSelf runs at Reconcile time, not at event time, because the watch event
// can arrive before the write call that caused it returns.
func (t *TypedTracker[R]) resolveSelf(c *Cause) {
	if c.Kind != KindEvent || c.rv == "" {
		return
	}
	if id, ok := t.self.isSelf(c.uid, c.rv, c.Managers); ok {
		c.Self, c.SelfReconcileID = true, id
		return
	}
	if fm := t.opts.FieldManager; fm != "" && len(c.Managers) == 1 && c.Managers[0] == fm {
		c.Self, c.SelfGuess = true, true
	}
}

func (t *TypedTracker[R]) report(ctx context.Context, req R, causes []Cause, recorded, dropped int, selfOnly, loop bool) {
	name := t.opts.Controller
	for _, c := range causes {
		causesTotal.WithLabelValues(name, string(c.Kind), c.Source.Kind, string(c.Event), c.Changed.String()).Inc()
	}
	coalescedEvents.WithLabelValues(name).Observe(float64(recorded))
	if selfOnly {
		selfTriggeredTotal.WithLabelValues(name).Inc()
	}

	l := log.FromContext(ctx)
	if v := l.V(1); v.Enabled() {
		self := 0
		lines := make([]string, len(causes))
		for i, c := range causes {
			lines[i] = c.String()
			if c.Self {
				self++
			}
		}
		kv := []any{"count", recorded, "self", self, "causes", lines}
		if dropped > 0 {
			kv = append(kv, "dropped", dropped)
		}
		v.Info("reconcile causes", kv...)
	}

	if !loop {
		return
	}
	loopsDetectedTotal.WithLabelValues(name).Inc()
	// Attach the event to the reconciled object when a cause is about it, else to the last cause's object.
	last := causes[len(causes)-1]
	if r, ok := any(req).(reconcile.Request); ok {
		if i := slices.IndexFunc(causes, func(c Cause) bool { return c.Object == r.NamespacedName }); i >= 0 {
			last = causes[i]
		}
	}
	l.Info("reconcile loop detected: each reconcile was triggered only by the previous one's writes",
		"threshold", t.opts.LoopThreshold, "window", t.opts.LoopWindow, "lastCause", last.String())
	if t.opts.Recorder != nil && last.Source.Kind != "" {
		ref := &metav1.PartialObjectMetadata{
			TypeMeta:   metav1.TypeMeta{APIVersion: last.Source.GroupVersion().String(), Kind: last.Source.Kind},
			ObjectMeta: metav1.ObjectMeta{Namespace: last.Object.Namespace, Name: last.Object.Name, UID: last.uid},
		}
		t.opts.Recorder.Eventf(ref, nil, "Warning", "ReconcileLoop", "Reconcile",
			"%d chained reconciles were triggered only by %s's own writes", t.opts.LoopThreshold, name)
	}
}
