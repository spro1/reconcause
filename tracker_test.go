package reconcause

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func newTestTracker() *Tracker {
	return New(Options{Controller: "test", Scheme: scheme.Scheme, RESTMapper: testMapper()})
}

func testMapper() meta.RESTMapper {
	m := meta.NewDefaultRESTMapper(nil)
	m.Add(appsv1.SchemeGroupVersion.WithKind("Deployment"), meta.RESTScopeNamespace)
	m.Add(corev1.SchemeGroupVersion.WithKind("Node"), meta.RESTScopeRoot)
	return m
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
	p := tr.recordPredicate(ownerKeys(schema.GroupKind{Group: "apps", Kind: "Deployment"}, func() bool { return true }))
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
	tr.self.add(writeKey{"u", "5"}, write{id: "rid-1"})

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
	w := newSelfWrites(2, "")
	_ = w.note(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "u", ResourceVersion: "1"}}, "", "", nil)
	if len(w.m) != 0 {
		t.Fatal("a write without a reconcileID must not be recorded")
	}
}

func TestSelfWritesEviction(t *testing.T) {
	w := newSelfWrites(2, "")
	for _, rv := range []string{"1", "2", "3"} {
		w.add(writeKey{"u", rv}, write{id: "r"})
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

func TestNoopWriteIsNotSelf(t *testing.T) {
	w := newSelfWrites(4, "")
	w.idFrom = func(context.Context) types.UID { return "rid" }
	obj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "u", ResourceVersion: "5"}}
	_ = w.note(context.Background(), obj, "5", "", nil) // server returned the same rv: nothing changed
	if _, ok := w.lookup("u", "5"); ok {
		t.Fatal("no-op write recorded; another writer's event would be marked self")
	}
	_ = w.note(context.Background(), obj, "4", "", nil)
	if _, ok := w.lookup("u", "5"); !ok {
		t.Fatal("real write not recorded")
	}
	_ = w.note(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "u", ResourceVersion: "6"}}, "5", "", errors.New("conflict"))
	if _, ok := w.lookup("u", "6"); ok {
		t.Fatal("failed write recorded")
	}
	// Server-side apply and unconditional writes carry no resourceVersion: a no-op returns
	// whoever wrote last, so such writes cannot be attributed and must not be recorded.
	_ = w.note(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "u", ResourceVersion: "215"}}, "", "", nil)
	if _, ok := w.lookup("u", "215"); ok {
		t.Fatal("write without a base resourceVersion recorded")
	}
	_ = w.note(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{UID: "n", ResourceVersion: "1"}}, created, "", nil)
	if _, ok := w.lookup("n", "1"); !ok {
		t.Fatal("create not recorded")
	}
}

func TestClientRecordsStatusAndSubResourceWrites(t *testing.T) {
	tr := newTestTracker()
	tr.self.idFrom = func(context.Context) types.UID { return "rid" }
	base := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithStatusSubresource(&appsv1.Deployment{}).Build()
	c := tr.Client(base)
	ctx := context.Background()
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "d", Namespace: "ns"}}
	if err := c.Create(ctx, d); err != nil {
		t.Fatal(err)
	}
	writes := []func() error{
		func() error { d.Status.ObservedGeneration = 1; return c.Status().Update(ctx, d) },
		func() error { d.Status.ObservedGeneration = 2; return c.SubResource("status").Update(ctx, d) },
		func() error { d.Labels = map[string]string{"a": "b"}; return c.Update(ctx, d) },
	}
	for i, write := range writes {
		if err := write(); err != nil {
			t.Fatal(err)
		}
		if _, ok := tr.self.lookup(d.UID, d.ResourceVersion); !ok {
			t.Errorf("write %d (rv %s) not recorded", i, d.ResourceVersion)
		}
	}
}

func TestOwnsClusterScopedOwner(t *testing.T) {
	tr := newTestTracker()
	_ = tr.Owns(&corev1.Node{})
	gvk := corev1.SchemeGroupVersion.WithKind("Node")
	p := tr.recordPredicate(ownerKeys(gvk.GroupKind(), namespacedFunc(tr.opts.RESTMapper, gvk)))
	yes := true
	child := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns", ResourceVersion: "1",
		OwnerReferences: []metav1.OwnerReference{{APIVersion: "v1", Kind: "Node", Name: "n1", Controller: &yes}}}}
	p.Create(event.CreateEvent{Object: child})
	if got, _ := tr.store.take(reconcile.Request{NamespacedName: types.NamespacedName{Name: "n1"}}, time.Now()); len(got) != 1 {
		t.Fatalf("cause not under the cluster-scoped key /n1: keys %v", tr.store.keys)
	}
}

func TestOwnsWithoutMapperPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	New(Options{Controller: "test", Scheme: scheme.Scheme}).Owns(&appsv1.Deployment{})
}

func TestPanicStillRecordsRetry(t *testing.T) {
	tr := newTestTracker()
	var subs int
	tr.Subscribe(func(reconcile.Request, Record) { subs++ })
	r := tr.Reconciler(reconcile.Func(func(context.Context, reconcile.Request) (reconcile.Result, error) {
		panic("boom")
	}))
	func() {
		defer func() { _ = recover() }()
		_, _ = r.Reconcile(context.Background(), key)
	}()
	got, _ := tr.store.take(key, time.Now())
	if len(got) != 1 || got[0].Kind != KindErrorRetry || subs != 1 {
		t.Fatalf("after panic: causes %+v, subscriber calls %d", got, subs)
	}
}

func TestFromReturnsACopy(t *testing.T) {
	tr := newTestTracker()
	var rec Record
	tr.Subscribe(func(_ reconcile.Request, r Record) { rec = r })
	r := tr.Reconciler(reconcile.Func(func(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
		From(ctx)[0].Kind = "changed"
		return reconcile.Result{}, nil
	}))
	_, _ = r.Reconcile(context.Background(), key)
	if rec.Causes[0].Kind != KindUnknown {
		t.Fatal("a change through From(ctx) leaked into the Record")
	}
}

func TestLoopThresholdMinimum(t *testing.T) {
	if tr := New(Options{Controller: "t", Scheme: scheme.Scheme, LoopThreshold: 1}); tr.opts.LoopThreshold != 2 {
		t.Fatalf("threshold %d", tr.opts.LoopThreshold)
	}
}

func TestClientSkipsWriteWithoutResourceVersion(t *testing.T) {
	tr := newTestTracker()
	tr.self.idFrom = func(context.Context) types.UID { return "rid" }
	c := tr.Client(fake.NewClientBuilder().WithScheme(scheme.Scheme).Build())
	ctx := context.Background()
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"}}
	if err := c.Create(ctx, cm); err != nil {
		t.Fatal(err)
	}
	blind := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"}, Data: map[string]string{"a": "b"}}
	if err := c.Patch(ctx, blind, client.MergeFrom(&corev1.ConfigMap{})); err != nil {
		t.Fatal(err)
	}
	if _, ok := tr.self.lookup(blind.UID, blind.ResourceVersion); ok {
		t.Fatal("patch of an object without resourceVersion recorded")
	}
}

// errMapper fails until ready is set, like a CRD installed after the manager starts.
type errMapper struct {
	meta.RESTMapper
	ready *bool
}

func (m errMapper) RESTMapping(gk schema.GroupKind, v ...string) (*meta.RESTMapping, error) {
	if !*m.ready {
		return nil, errors.New("no match")
	}
	return m.RESTMapper.RESTMapping(gk, v...)
}

func TestNamespacedFuncRetriesUntilMapped(t *testing.T) {
	ready := false
	f := namespacedFunc(errMapper{testMapper(), &ready}, corev1.SchemeGroupVersion.WithKind("Node"))
	if !f() {
		t.Fatal("unknown scope must assume namespaced")
	}
	ready = true
	if f() {
		t.Fatal("cluster-scoped Node not detected once the mapper answers")
	}
	ready = false
	if f() {
		t.Fatal("answer not cached")
	}
}

func TestLoopWarningEvent(t *testing.T) {
	rec := events.NewFakeRecorder(4)
	tr := New(Options{Controller: "test", Scheme: scheme.Scheme, LoopThreshold: 2, Recorder: rec})
	self := func(id types.UID, obj types.NamespacedName) Cause {
		return Cause{Kind: KindEvent, Self: true, SelfReconcileID: id, Object: obj,
			Source: appsv1.SchemeGroupVersion.WithKind("Deployment")}
	}
	child := types.NamespacedName{Namespace: "ns", Name: "child"}
	// run "" (event) -> run a (self, depth 1) -> run b (self, depth 2 = threshold)
	tr.store.selfDepth(key, "r0", nil, false, time.Now(), time.Minute)
	tr.store.selfDepth(key, "r1", []Cause{self("r0", child)}, true, time.Now(), time.Minute)
	causes := []Cause{self("r1", child), self("r1", key.NamespacedName)}
	d := tr.store.selfDepth(key, "r2", causes, true, time.Now(), time.Minute)
	tr.report(context.Background(), key, causes, 2, 0, true, d == tr.opts.LoopThreshold)
	select {
	case e := <-rec.Events:
		if !strings.Contains(e, "ReconcileLoop") {
			t.Fatalf("event %q", e)
		}
	default:
		t.Fatal("no loop warning event")
	}

	// A cause without GVK cannot be referenced: no event, no panic.
	tr.report(context.Background(), key, []Cause{{Kind: KindEvent, Self: true}}, 1, 0, true, true)
	if len(rec.Events) != 0 {
		t.Fatal("event emitted for an object without kind")
	}
}

// lookup is isSelf without the field-manager check, for tests of the record itself.
func (w *selfWrites) lookup(uid types.UID, rv string) (types.UID, bool) {
	return w.isSelf(uid, rv, nil)
}

func TestIsSelfRejectsAnotherManagersEvent(t *testing.T) {
	w := newSelfWrites(4, "")
	w.add(writeKey{"u", "215"}, write{id: "rid", manager: "me"})
	for _, tc := range []struct {
		managers []string
		self     bool
	}{
		{[]string{"me"}, true},
		{nil, true}, // same-second repeat: managedFields show no change, trust the match
		{[]string{"kubectl"}, false},
		{[]string{"kubectl", "me"}, true},
	} {
		if _, got := w.isSelf("u", "215", tc.managers); got != tc.self {
			t.Errorf("managers %v: self=%v, want %v", tc.managers, got, tc.self)
		}
	}
}

func TestManagerNameSources(t *testing.T) {
	learnFrom := func(managers ...string) *corev1.ConfigMap {
		o := &corev1.ConfigMap{}
		for _, m := range managers {
			o.ManagedFields = append(o.ManagedFields, metav1.ManagedFieldsEntry{Manager: m})
		}
		return o
	}
	w := newSelfWrites(4, "")
	if w.manager("") != "" {
		t.Fatal("unknown manager must stay empty")
	}
	w.learn(learnFrom("a", "b")) // ambiguous: not learned
	if w.manager("") != "" {
		t.Fatal("learned from an object with two managers")
	}
	w.learn(learnFrom("op", "op"))
	w.learn(learnFrom("later"))
	if got := w.manager(""); got != "op" {
		t.Fatalf("learned %q, want the first unambiguous manager", got)
	}
	if got := newSelfWrites(4, "configured").manager(""); got != "configured" {
		t.Fatalf("Options.FieldManager not used: %q", got)
	}
	if got := w.manager("per-call"); got != "per-call" {
		t.Fatalf("per-call field owner not preferred: %q", got)
	}
}
