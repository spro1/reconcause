package reconcause

import (
	"context"
	"errors"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func newTestTracker() *Tracker {
	return New(Options{Controller: "test", Scheme: scheme.Scheme})
}

var key = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "parent"}}

// fakePQ records what reached the real queue, and whether the store already had the cause then.
type fakePQ struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	tr       *Tracker
	opts     []priorityqueue.AddOpts
	recorded bool
}

func (q *fakePQ) AddWithOpts(o priorityqueue.AddOpts, items ...reconcile.Request) {
	q.opts = append(q.opts, o)
	q.recorded = q.tr.store.keys[items[0]] != nil && len(q.tr.store.keys[items[0]].causes) > 0
}
func (q *fakePQ) GetWithPriority() (reconcile.Request, int, bool) {
	return reconcile.Request{}, 0, false
}

func TestHandlerKeepsPriorityAndRecordsFirst(t *testing.T) {
	tr := newTestTracker()
	q := &fakePQ{tr: tr}
	h := tr.Handler(handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{key}
	}))
	obj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cfg", Namespace: "ns", ResourceVersion: "1"}}
	h.Create(context.Background(), event.CreateEvent{Object: obj, IsInInitialList: true}, q)

	if len(q.opts) != 1 || q.opts[0].Priority == nil || *q.opts[0].Priority != handler.LowPriority {
		t.Fatalf("initial-list priority lost: %+v", q.opts)
	}
	if !q.recorded {
		t.Fatal("cause must be stored before the request reaches the queue")
	}
	got, _ := tr.store.take(key, time.Now())
	if len(got) != 1 || got[0].Kind != KindInitialList || got[0].Source.Kind != "ConfigMap" || got[0].Object.Name != "cfg" {
		t.Fatalf("got %+v", got)
	}
}

func TestOwnsRecordsControllerOwnerOnly(t *testing.T) {
	tr := newTestTracker()
	_ = tr.Owns(&appsv1.Deployment{}) // must not panic for a scheme type
	p := tr.recordPredicate(ownerKeys(schema.GroupKind{Group: "apps", Kind: "Deployment"}))
	yes := true
	child := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns", ResourceVersion: "1",
		OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "apps/v1", Kind: "Deployment", Name: "parent", Controller: &yes},
			{APIVersion: "v1", Kind: "Pod", Name: "other"},
		}}}
	other := child.DeepCopy()
	other.OwnerReferences[0].APIVersion = "example.com/v1" // same Kind, other group
	for _, o := range []*corev1.ConfigMap{child, other} {
		if !p.Create(event.CreateEvent{Object: o}) {
			t.Fatal("recording predicate must not filter")
		}
	}
	got, _ := tr.store.take(key, time.Now())
	if len(got) != 1 || got[0].Object.Name != "c" {
		t.Fatalf("got %+v", got)
	}
	if len(tr.store.keys) != 1 {
		t.Fatalf("unexpected keys %v", tr.store.keys)
	}
}

func TestReconcilerCausesAndResults(t *testing.T) {
	tr := newTestTracker()
	var seen [][]Cause
	results := []struct {
		res reconcile.Result
		err error
	}{
		{reconcile.Result{RequeueAfter: time.Millisecond}, nil},
		{reconcile.Result{}, errors.New("boom")},
		{reconcile.Result{}, reconcile.TerminalError(errors.New("stop"))},
		{reconcile.Result{}, nil},
	}
	i := 0
	r := tr.Reconciler(reconcile.Func(func(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
		seen = append(seen, From(ctx))
		out := results[i]
		i++
		return out.res, out.err
	}))
	tr.store.add(key, Cause{Kind: KindEvent, At: time.Now()})
	for range results {
		time.Sleep(2 * time.Millisecond)
		_, _ = r.Reconcile(context.Background(), key)
	}
	want := []Kind{KindEvent, KindRequeueAfter, KindErrorRetry, KindUnknown}
	for i, k := range want {
		if len(seen[i]) != 1 || seen[i][0].Kind != k {
			t.Errorf("run %d: got %+v want %s", i, seen[i], k)
		}
	}
}

func TestSelfDetection(t *testing.T) {
	tr := New(Options{Controller: "test", Scheme: scheme.Scheme, FieldManager: "me"})
	tr.self.add(writeKey{"u", "5"}, "rid-1")

	c := Cause{Kind: KindEvent, uid: "u", rv: "5"}
	tr.resolveSelf(&c)
	if !c.Self || c.SelfGuess || c.SelfReconcileID != "rid-1" {
		t.Fatalf("recorded write not matched: %+v", c)
	}
	g := Cause{Kind: KindEvent, uid: "u", rv: "6", Managers: []string{"me"}}
	tr.resolveSelf(&g)
	if !g.Self || !g.SelfGuess {
		t.Fatalf("field manager guess missing: %+v", g)
	}
	n := Cause{Kind: KindEvent, uid: "u", rv: "7", Managers: []string{"me", "kubectl"}}
	tr.resolveSelf(&n)
	if n.Self {
		t.Fatal("a change by another manager too must not count as self")
	}
}

func TestNoteOutsideReconcileIsIgnored(t *testing.T) {
	w := newSelfWrites(2)
	_ = w.note(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "u", ResourceVersion: "1"}}, nil)
	if len(w.m) != 0 {
		t.Fatal("a write without a reconcileID must not be recorded")
	}
}

func TestSelfWritesEviction(t *testing.T) {
	w := newSelfWrites(2)
	for _, rv := range []string{"1", "2", "3"} {
		w.add(writeKey{"u", rv}, "r")
	}
	if _, ok := w.lookup("u", "1"); ok {
		t.Fatal("oldest write not evicted")
	}
	if _, ok := w.lookup("u", "3"); !ok {
		t.Fatal("newest write missing")
	}
	if len(w.m) != 2 {
		t.Fatalf("map size %d", len(w.m))
	}
}

func TestDisabledPassesThrough(t *testing.T) {
	tr := New(Options{Controller: "test", Scheme: scheme.Scheme, Disabled: true})
	h := &handler.EnqueueRequestForObject{}
	if tr.Handler(h) != handler.EventHandler(h) {
		t.Fatal("handler wrapped while disabled")
	}
}

// BenchmarkPredicateUpdate is the full informer-goroutine cost of one Update event via For().
func BenchmarkPredicateUpdate(b *testing.B) {
	tr := newTestTracker()
	p := tr.recordPredicate(func(_, obj client.Object) []reconcile.Request { return []reconcile.Request{key} })
	old := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "parent", Namespace: "ns", ResourceVersion: "1", Generation: 1}}
	obj := old.DeepCopy()
	obj.ResourceVersion = "2"
	e := event.UpdateEvent{ObjectOld: old, ObjectNew: obj}
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		p.Update(e)
		if i%16 == 0 {
			tr.store.take(key, time.Now())
		}
	}
}
