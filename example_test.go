package reconcause_test

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/spro1/reconcause"
)

type AppReconciler struct{ client.Client }

func (r *AppReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	// Causes are for logs and metrics only; reconcile logic must not depend on them.
	for _, c := range reconcause.From(ctx) {
		log.FromContext(ctx).V(2).Info("cause", "cause", c.String())
	}
	return reconcile.Result{}, nil
}

// Wire a tracker into a controller built with the builder.
func Example() {
	var mgr ctrl.Manager // from ctrl.NewManager

	tr := reconcause.New(reconcause.Options{Controller: "app", Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper()})
	_ = ctrl.NewControllerManagedBy(mgr).
		Named("app").
		For(&appsv1.Deployment{}, tr.For()).
		Owns(&corev1.ConfigMap{}, tr.Owns(&appsv1.Deployment{})).
		Watches(&corev1.Secret{}, tr.Handler(handler.EnqueueRequestsFromMapFunc(
			func(_ context.Context, o client.Object) []reconcile.Request {
				return []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(o)}}
			}))).
		Complete(tr.Reconciler(&AppReconciler{Client: tr.Client(mgr.GetClient())}))
}
