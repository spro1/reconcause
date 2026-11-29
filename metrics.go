package reconcause

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Object names never go into labels: cardinality must not grow with the cluster.
var (
	causesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "reconcause_causes_total",
		Help: "Reconcile causes by kind, source kind, event and changed parts.",
	}, []string{"controller", "kind", "source_kind", "event", "changed"})
	selfTriggeredTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "reconcause_self_triggered_total",
		Help: "Reconciles whose every cause was this controller's own write.",
	}, []string{"controller"})
	coalescedEvents = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "reconcause_coalesced_events",
		Help:    "Recorded causes merged into one Reconcile (0 = unknown).",
		Buckets: []float64{0, 1, 2, 3, 5, 8, 13},
	}, []string{"controller"})
	loopsDetectedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "reconcause_loops_detected_total",
		Help: "Self-triggered reconcile loops detected.",
	}, []string{"controller"})
	droppedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "reconcause_dropped_total",
		Help: "Causes not kept because a store limit was reached.",
	}, []string{"controller", "reason"})
)

func init() {
	metrics.Registry.MustRegister(causesTotal, selfTriggeredTotal, coalescedEvents, loopsDetectedTotal, droppedTotal)
}
