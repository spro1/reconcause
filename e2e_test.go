package reconcause_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/spro1/reconcause"
	"github.com/spro1/reconcause/reconcausetest"
)

const (
	annLoop    = "test/loop"    // reconciler bumps status on every run
	annRequeue = "test/requeue" // reconciler returns RequeueAfter
	annStale   = "test/stale"   // reconciler sends a no-op patch from a copy another writer just made stale
)

// testReconciler keeps a child ConfigMap and status.observedGeneration in sync.
// other is a client of a different field manager, used to race the reconciler.
type testReconciler struct{ c, other client.Client }

func (r *testReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var d appsv1.Deployment
	if err := r.c.Get(ctx, req.NamespacedName, &d); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	child := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: d.Name + "-child", Namespace: d.Namespace}}
	if err := r.c.Get(ctx, client.ObjectKeyFromObject(child), child); apierrors.IsNotFound(err) {
		if err := controllerutil.SetControllerReference(&d, child, scheme.Scheme); err != nil {
			return reconcile.Result{}, err
		}
		if err := r.c.Create(ctx, child); err != nil {
			return reconcile.Result{}, err
		}
	} else if err != nil {
		return reconcile.Result{}, err
	}

	if d.Annotations[annStale] == "true" && child.Labels["stale"] != "done" {
		stale := child.DeepCopy()
		child.Labels = map[string]string{"stale": "done"}
		if err := r.other.Update(ctx, child); err != nil { // another writer gets in first
			return reconcile.Result{}, err
		}
		noop := stale.DeepCopy() // unlocked merge patch with nothing to change
		if err := r.c.Patch(ctx, noop, client.MergeFrom(stale)); err != nil {
			return reconcile.Result{}, err
		}
		if noop.ResourceVersion != child.ResourceVersion {
			return reconcile.Result{}, fmt.Errorf("no-op patch got rv %s, want the other writer's %s", noop.ResourceVersion, child.ResourceVersion)
		}
	}

	write := d.Status.ObservedGeneration != d.Generation
	if d.Annotations[annLoop] == "true" {
		d.Status.CollisionCount = ptr.To(ptr.Deref(d.Status.CollisionCount, 0) + 1)
		write = true
	}
	if write {
		d.Status.ObservedGeneration = d.Generation
		if err := r.c.Status().Update(ctx, &d); err != nil {
			return reconcile.Result{}, err
		}
	}
	if d.Annotations[annRequeue] == "true" {
		return reconcile.Result{RequeueAfter: 300 * time.Millisecond}, nil
	}
	return reconcile.Result{}, nil
}

type harness struct {
	tr     *reconcause.Tracker
	rec    *reconcausetest.Recorder
	cancel context.CancelFunc
	done   chan error
}

func startManager(t *testing.T, cfg *rest.Config, other client.Client) *harness {
	t.Helper()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme.Scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	if err != nil {
		t.Fatal(err)
	}
	tr := reconcause.New(reconcause.Options{Controller: "e2e", Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper(), LoopThreshold: 3})
	h := &harness{tr: tr, rec: reconcausetest.NewRecorder(tr), done: make(chan error, 1)}
	// A run can read a stale cache, conflict on its status write and be retried; with the
	// legacy queue (v0.22) that retry runs separately and shows as Unknown. Not under test here.
	h.rec.IgnoreRetries = true

	err = ctrl.NewControllerManagedBy(mgr).
		Named("e2e").
		For(&appsv1.Deployment{}, tr.For()).
		Owns(&corev1.ConfigMap{}, tr.Owns(&appsv1.Deployment{})).
		Watches(&corev1.Secret{}, tr.Handler(handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, o client.Object) []reconcile.Request {
				return []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(o)}}
			}))).
		Complete(tr.Reconciler(&testReconciler{c: tr.Client(mgr.GetClient()), other: other}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	go func() { h.done <- mgr.Start(ctx) }()
	return h
}

func (h *harness) stop(t *testing.T) {
	h.cancel()
	if err := <-h.done; err != nil {
		t.Error(err)
	}
}

func assets(t *testing.T) string {
	if p := os.Getenv("KUBEBUILDER_ASSETS"); p != "" {
		return p
	}
	home, _ := os.UserHomeDir()
	for _, base := range []string{
		filepath.Join(home, "Library/Application Support/io.kubebuilder.envtest/k8s"),
		filepath.Join(home, ".local/share/kubebuilder-envtest/k8s"),
	} {
		if m, _ := filepath.Glob(filepath.Join(base, "*")); len(m) > 0 {
			return m[len(m)-1]
		}
	}
	t.Skip("envtest binaries not found; run setup-envtest or set KUBEBUILDER_ASSETS")
	return ""
}

func has(runs []reconcausetest.Run, pred func(reconcause.Cause) bool) bool {
	for _, r := range runs {
		if slices.ContainsFunc(r.Causes, pred) {
			return true
		}
	}
	return false
}

func TestEnvtest(t *testing.T) {
	if testing.Short() {
		t.Skip("envtest")
	}
	level := zapcore.InfoLevel
	if testing.Verbose() {
		level = zapcore.Level(-1) // V(1): the per-reconcile cause log
	}
	log.SetLogger(zap.New(zap.UseDevMode(true), zap.Level(level), zap.WriteTo(os.Stderr)))

	env := &envtest.Environment{BinaryAssetsDirectory: assets(t)}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	base, err := client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	k := client.WithFieldOwner(base, "tester")
	ctx := context.Background()
	key := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "web"}}
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}},
			},
		},
	}
	patch := func(t *testing.T, obj client.Object, mut func()) {
		t.Helper()
		if err := k.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			t.Fatal(err)
		}
		before := obj.DeepCopyObject().(client.Object)
		mut()
		if err := k.Patch(ctx, obj, client.MergeFrom(before)); err != nil {
			t.Fatal(err)
		}
	}

	h := startManager(t, cfg, k)
	rec := h.rec
	// Objects that exist before the watch starts arrive as InitialList; reconcile one
	// first so "web" is seen as a real Create.
	warm := deploy.DeepCopy()
	warm.Name = "warm"
	if err := k.Create(ctx, warm); err != nil {
		t.Fatal(err)
	}
	rec.EventuallySettled(t, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(warm)}, 10*time.Second)

	t.Run("create", func(t *testing.T) {
		if err := k.Create(ctx, deploy); err != nil {
			t.Fatal(err)
		}
		rec.EventuallySettled(t, key, 10*time.Second)
		runs := rec.Runs(key)
		if c := runs[0].Causes[0]; c.Kind != reconcause.KindEvent || c.Event != reconcause.EventCreate ||
			c.Source.Kind != "Deployment" || c.Self || !slices.Contains(c.Managers, "tester") {
			t.Errorf("first cause = %+v", c)
		}
		if !has(runs, func(c reconcause.Cause) bool {
			return c.Source.Kind == "ConfigMap" && c.Event == reconcause.EventCreate && c.Self
		}) {
			t.Error("child creation by the controller not marked self")
		}
		if !has(runs, func(c reconcause.Cause) bool {
			return c.Source.Kind == "Deployment" && c.Changed == reconcause.ChangedStatus && c.Self && c.SelfReconcileID == runs[0].ReconcileID
		}) {
			t.Error("own status write not marked self with the writing reconcileID")
		}
		rec.ExpectNoSelfLoop(t, key)
		rec.ExpectReconciles(t, key, reconcausetest.AtMost(3))
	})

	t.Run("spec change", func(t *testing.T) {
		rec.Reset(key)
		patch(t, deploy, func() { deploy.Spec.Replicas = ptr.To[int32](2) })
		rec.EventuallySettled(t, key, 10*time.Second)
		runs := rec.Runs(key)
		// Managers is not checked: managedFields times have 1s resolution, so a second write by
		// "tester" within the same second as Create leaves its entry unchanged.
		if c := runs[0].Causes[0]; c.Changed != reconcause.ChangedSpec || c.Self {
			t.Errorf("first cause = %+v", c)
		}
		rec.ExpectReconciles(t, key, reconcausetest.AtMost(2)) // the change, then the status echo
		rec.ExpectNoSelfLoop(t, key)
	})

	t.Run("child change", func(t *testing.T) {
		rec.Reset(key)
		child := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "web-child", Namespace: "default"}}
		patch(t, child, func() { child.Labels = map[string]string{"touched": "yes"} })
		rec.EventuallySettled(t, key, 10*time.Second)
		rec.ExpectReconciles(t, key, reconcausetest.Exactly(1))
		c := rec.Runs(key)[0].Causes[0]
		if c.Source.Kind != "ConfigMap" || c.Changed != reconcause.ChangedLabels || c.Self || !slices.Equal(c.Managers, []string{"tester"}) {
			t.Errorf("cause = %+v", c)
		}
	})

	t.Run("watches", func(t *testing.T) {
		rec.Reset(key)
		if err := k.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"}}); err != nil {
			t.Fatal(err)
		}
		rec.EventuallySettled(t, key, 10*time.Second)
		if c := rec.Runs(key)[0].Causes[0]; c.Source.Kind != "Secret" || c.Event != reconcause.EventCreate || c.Object.Name != "web" {
			t.Errorf("cause = %+v", c)
		}
	})

	t.Run("requeue after", func(t *testing.T) {
		rec.Reset(key)
		patch(t, deploy, func() { deploy.Annotations = map[string]string{annRequeue: "true"} })
		deadline := time.Now().Add(10 * time.Second)
		for !has(rec.Runs(key), func(c reconcause.Cause) bool {
			return c.Kind == reconcause.KindRequeueAfter && c.After == 300*time.Millisecond
		}) {
			if time.Now().After(deadline) {
				t.Fatalf("no RequeueAfter cause: %+v", rec.Runs(key))
			}
			time.Sleep(50 * time.Millisecond)
		}
		patch(t, deploy, func() { delete(deploy.Annotations, annRequeue) })
		rec.EventuallySettled(t, key, 10*time.Second)
	})

	t.Run("self loop", func(t *testing.T) {
		rec.Reset(key)
		before := loopsDetected(t)
		patch(t, deploy, func() { deploy.Annotations = map[string]string{annLoop: "true"} })
		deadline := time.Now().Add(10 * time.Second)
		for loopsDetected(t) == before {
			if time.Now().After(deadline) {
				t.Fatal("loop not detected")
			}
			time.Sleep(50 * time.Millisecond)
		}
		patch(t, deploy, func() { delete(deploy.Annotations, annLoop) })
		rec.EventuallySettled(t, key, 10*time.Second)
		maxDepth := 0
		for _, r := range rec.Runs(key) {
			maxDepth = max(maxDepth, r.SelfDepth)
		}
		if maxDepth < 3 {
			t.Errorf("max self depth %d, want >= 3", maxDepth)
		}
	})

	t.Run("stale no-op patch is not self", func(t *testing.T) {
		rec.Reset(key)
		patch(t, deploy, func() { deploy.Annotations = map[string]string{annStale: "true"} })
		rec.EventuallySettled(t, key, 10*time.Second)
		isTesterLabel := func(c reconcause.Cause) bool {
			return c.Source.Kind == "ConfigMap" && c.Changed == reconcause.ChangedLabels && slices.Contains(c.Managers, "tester")
		}
		if !has(rec.Runs(key), isTesterLabel) {
			t.Fatalf("tester's child edit not seen:\n%+v", rec.Runs(key))
		}
		if has(rec.Runs(key), func(c reconcause.Cause) bool { return isTesterLabel(c) && c.Self }) {
			t.Error("another writer's edit marked self after the controller's no-op patch returned its resourceVersion")
		}
		patch(t, deploy, func() { delete(deploy.Annotations, annStale) })
		rec.EventuallySettled(t, key, 10*time.Second)
	})

	t.Run("restart lists initial objects", func(t *testing.T) {
		h.stop(t)
		h2 := startManager(t, cfg, k)
		defer h2.stop(t)
		h2.rec.EventuallySettled(t, key, 10*time.Second)
		if c := h2.rec.Runs(key)[0].Causes; !slices.ContainsFunc(c, func(c reconcause.Cause) bool {
			return c.Kind == reconcause.KindInitialList && c.Source.Kind == "Deployment"
		}) {
			t.Errorf("first run after restart: %+v", c)
		}
	})
}

func loopsDetected(t *testing.T) float64 {
	t.Helper()
	mfs, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "reconcause_loops_detected_total" {
			continue
		}
		var sum float64
		for _, m := range mf.GetMetric() {
			sum += m.GetCounter().GetValue()
		}
		return sum
	}
	return 0
}
