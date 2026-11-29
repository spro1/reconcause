package otel

import (
	"context"
	"errors"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/spro1/reconcause"
)

func TestSpanCarriesCauses(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	tr := reconcause.New(reconcause.Options{Controller: "otel", Scheme: scheme.Scheme})

	var inner trace.SpanContext
	r := tr.Reconciler(Reconciler(reconcile.Func(func(ctx context.Context, _ reconcile.Request) (reconcile.Result, error) {
		inner = trace.SpanContextFromContext(ctx)
		return reconcile.Result{}, errors.New("boom")
	}), tp))

	_, _ = r.Reconcile(context.Background(), reconcile.Request{})

	spans := sr.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans", len(spans))
	}
	s := spans[0]
	if s.SpanContext().SpanID() != inner.SpanID() {
		t.Error("reconciler did not get the span in its context")
	}
	// Nothing recorded the request, so the tracker reports one Unknown cause.
	if ev := s.Events(); len(ev) < 1 || ev[0].Name != "cause" || ev[0].Attributes[1].Value.AsString() != "Unknown" {
		t.Errorf("events = %+v", ev)
	}
	if ev := s.Events(); len(ev) > 0 && ev[0].Time.Before(s.StartTime()) {
		t.Error("cause event before span start")
	}
	if s.Status().Description != "boom" {
		t.Errorf("status = %+v", s.Status())
	}
}
