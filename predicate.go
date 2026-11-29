package reconcause

import (
	"fmt"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/api/meta"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// For returns the predicates option for builder.For. Pass your own predicates here
// instead of a second WithPredicates: the builder keeps only the last one, and the
// recording predicate must run last so it sees only events that will be enqueued.
func (t *Tracker) For(preds ...predicate.Predicate) builder.Predicates {
	return t.withRecorder(preds, func(old, obj client.Object) []reconcile.Request {
		return []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(obj)}}
	})
}

// Owns returns the predicates option for builder.Owns(obj, ...). owner is the type
// passed to builder.For. Like the builder, only the controller owner reference counts;
// with builder.MatchEveryOwner use Watches with Handler(handler.EnqueueRequestForOwner(...)).
// It panics when owner is not in Options.Scheme or Options.RESTMapper is nil.
func (t *Tracker) Owns(owner client.Object, preds ...predicate.Predicate) builder.Predicates {
	gvk, err := apiutil.GVKForObject(owner, t.opts.Scheme)
	if err != nil {
		panic(fmt.Sprintf("reconcause: Owns: %v", err))
	}
	if t.opts.RESTMapper == nil {
		panic("reconcause: Owns needs Options.RESTMapper (mgr.GetRESTMapper())")
	}
	return t.withRecorder(preds, ownerKeys(gvk.GroupKind(), namespacedFunc(t.opts.RESTMapper, gvk)))
}

// namespacedFunc reports whether gvk is namespaced, asking the mapper until it answers
// (a CRD may be installed after setup). Until then it assumes namespaced.
func namespacedFunc(m meta.RESTMapper, gvk schema.GroupVersionKind) func() bool {
	var known, namespaced atomic.Bool
	return func() bool {
		if known.Load() {
			return namespaced.Load()
		}
		mapping, err := m.RESTMapping(gvk.GroupKind(), gvk.Version)
		if err != nil {
			return true
		}
		namespaced.Store(mapping.Scope.Name() == meta.RESTScopeNameNamespace)
		known.Store(true)
		return namespaced.Load()
	}
}

func ownerKeys(gk schema.GroupKind, namespaced func() bool) func(old, obj client.Object) []reconcile.Request {
	return func(old, obj client.Object) []reconcile.Request {
		var out []reconcile.Request
		for _, o := range []client.Object{old, obj} {
			if o == nil {
				continue
			}
			r, ok := controllerOwner(o, gk)
			if !ok {
				continue
			}
			if !namespaced() { // same as handler.EnqueueRequestForOwner for root-scoped owners
				r.Namespace = ""
			}
			if !containsReq(out, r) {
				out = append(out, r)
			}
		}
		return out
	}
}

func controllerOwner(obj client.Object, gk schema.GroupKind) (reconcile.Request, bool) {
	ref := metav1.GetControllerOf(obj)
	if ref == nil || ref.Kind != gk.Kind {
		return reconcile.Request{}, false
	}
	if g, err := schema.ParseGroupVersion(ref.APIVersion); err != nil || g.Group != gk.Group {
		return reconcile.Request{}, false
	}
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: ref.Name}}, true
}

func containsReq(rs []reconcile.Request, r reconcile.Request) bool {
	for _, x := range rs {
		if x == r {
			return true
		}
	}
	return false
}

func (t *Tracker) withRecorder(preds []predicate.Predicate, keys func(old, obj client.Object) []reconcile.Request) builder.Predicates {
	if t.opts.Disabled {
		return builder.WithPredicates(preds...)
	}
	return builder.WithPredicates(append(append([]predicate.Predicate(nil), preds...), t.recordPredicate(keys))...)
}

// recordPredicate stores the event's cause under every key and never filters.
func (t *Tracker) recordPredicate(keys func(old, obj client.Object) []reconcile.Request) predicate.Funcs {
	rec := func(old, obj client.Object, c Cause) bool {
		for _, k := range keys(old, obj) {
			t.store.add(k, c)
		}
		return true
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return rec(nil, e.Object, t.cause(EventCreate, nil, e.Object, e.IsInInitialList))
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return rec(e.ObjectOld, e.ObjectNew, t.cause(EventUpdate, e.ObjectOld, e.ObjectNew, false))
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return rec(nil, e.Object, t.cause(EventDelete, nil, e.Object, false))
		},
		GenericFunc: func(e event.GenericEvent) bool {
			return rec(nil, e.Object, t.cause(EventGeneric, nil, e.Object, false))
		},
	}
}
