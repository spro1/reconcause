// Package otel puts reconcause causes on an OpenTelemetry span. It is a separate module so the
// main module does not depend on OpenTelemetry.
package otel

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/spro1/reconcause"
)

const scope = "github.com/spro1/reconcause/otel"

// Reconciler starts a "reconcile" span per call with one event per cause, then calls r with
// the span in its context. Put it inside the tracker so the causes are available:
//
//	tr.Reconciler(otel.Reconciler(r, nil))
//
// A nil tp uses the global TracerProvider.
func Reconciler[R comparable](r reconcile.TypedReconciler[R], tp trace.TracerProvider) reconcile.TypedReconciler[R] {
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	tracer := tp.Tracer(scope)
	return reconcile.TypedFunc[R](func(ctx context.Context, req R) (reconcile.Result, error) {
		causes := reconcause.From(ctx)
		self := 0
		for _, c := range causes {
			if c.Self {
				self++
			}
		}
		ctx, span := tracer.Start(ctx, "reconcile", trace.WithAttributes(
			attribute.String("reconcile.id", string(controller.ReconcileIDFromContext(ctx))),
			attribute.Int("reconcause.count", len(causes)),
			attribute.Int("reconcause.self", self),
		))
		defer span.End()
		for _, c := range causes {
			// Cause times precede the span; some backends drop events outside it, so keep the
			// event at span time and carry the original time as an attribute.
			span.AddEvent("cause", trace.WithAttributes(
				attribute.String("reconcause.at", c.At.Format(time.RFC3339Nano)),
				attribute.String("reconcause.kind", string(c.Kind)),
				attribute.String("reconcause.source_kind", c.Source.Kind),
				attribute.String("reconcause.object", c.Object.String()),
				attribute.String("reconcause.event", string(c.Event)),
				attribute.String("reconcause.changed", c.Changed.String()),
				attribute.StringSlice("reconcause.managers", c.Managers),
				attribute.Bool("reconcause.self", c.Self),
			))
		}
		res, err := r.Reconcile(ctx, req)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return res, err
	})
}
