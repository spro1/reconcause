// Command demo runs a small controller against a real cluster so reconcause output can be seen.
//
// It only reads and writes inside one namespace, and only acts on Deployments labeled
// reconcause-demo=true. See README.md next to this file.
package main

import (
	"context"
	"flag"
	"os"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/spro1/reconcause"
)

const (
	label     = "reconcause-demo"        // =true on Deployments this demo acts on
	targetLbl = "reconcause-demo/target" // on a ConfigMap: name of the Deployment it triggers
	loopAnn   = "reconcause-demo/loop"   // =true: rewrite the child ConfigMap on every run
	maxBumps  = 10                       // loop mode stops after this many self writes
)

func main() {
	var ns, metricsAddr string
	flag.StringVar(&ns, "namespace", "reconcause-demo", "the only namespace the demo watches and writes")
	flag.StringVar(&metricsAddr, "metrics-bind-address", "127.0.0.1:8080", "metrics endpoint (local only by default)")
	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Cache:   cache.Options{DefaultNamespaces: map[string]cache.Config{ns: {}}},
		Metrics: metricsserver.Options{BindAddress: metricsAddr},
	})
	if err != nil {
		log.Log.Error(err, "manager")
		os.Exit(1)
	}

	tr := reconcause.New(reconcause.Options{
		Controller: "demo",
		Scheme:     mgr.GetScheme(),
		RESTMapper: mgr.GetRESTMapper(),
		Recorder:   mgr.GetEventRecorder("reconcause-demo"),
	})
	err = ctrl.NewControllerManagedBy(mgr).
		Named("demo").
		For(&appsv1.Deployment{}, tr.For(predicate.NewPredicateFuncs(func(o client.Object) bool {
			return o.GetLabels()[label] == "true"
		}))).
		Owns(&corev1.ConfigMap{}, tr.Owns(&appsv1.Deployment{})).
		Watches(&corev1.ConfigMap{}, tr.Handler(handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, o client.Object) []reconcile.Request {
				if t := o.GetLabels()[targetLbl]; t != "" {
					return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: o.GetNamespace(), Name: t}}}
				}
				return nil
			}))).
		Complete(tr.Reconciler(&demo{c: tr.Client(mgr.GetClient())}))
	if err != nil {
		log.Log.Error(err, "controller")
		os.Exit(1)
	}
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		log.Log.Error(err, "start")
		os.Exit(1)
	}
}

type demo struct{ c client.Client }

// Reconcile keeps one child ConfigMap per Deployment. Causes are printed by reconcause at -v 1
// (--zap-log-level=debug); the reconciler itself never looks at them.
func (r *demo) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var d appsv1.Deployment
	if err := r.c.Get(ctx, req.NamespacedName, &d); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	if d.Labels[label] != "true" {
		return reconcile.Result{}, nil // a ConfigMap pointed at a Deployment the demo does not own
	}
	child := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: d.Name + "-demo", Namespace: d.Namespace}}
	err := r.c.Get(ctx, client.ObjectKeyFromObject(child), child)
	if apierrors.IsNotFound(err) {
		if err := controllerutil.SetControllerReference(&d, child, r.c.Scheme()); err != nil {
			return reconcile.Result{}, err
		}
		child.Data = map[string]string{"bumps": "0"}
		return reconcile.Result{}, r.c.Create(ctx, child)
	}
	if err != nil {
		return reconcile.Result{}, err
	}

	if d.Annotations[loopAnn] == "true" {
		n, _ := strconv.Atoi(child.Data["bumps"])
		if n < maxBumps { // every write triggers the next run through Owns: a deliberate loop
			if child.Data == nil {
				child.Data = map[string]string{}
			}
			child.Data["bumps"] = strconv.Itoa(n + 1)
			return reconcile.Result{}, r.c.Update(ctx, child)
		}
	}
	return reconcile.Result{}, nil
}
