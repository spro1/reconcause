package reconcause

import (
	"maps"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// classify turns one informer event into a Cause. It runs on the informer goroutine,
// so it only does shallow comparisons. Source is filled by the caller.
func classify(et EventType, old, obj client.Object, initial bool) Cause {
	c := Cause{Kind: KindEvent, Event: et, At: time.Now()}
	if obj == nil {
		return c
	}
	c.Object = types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}
	c.uid, c.rv = obj.GetUID(), obj.GetResourceVersion()

	switch et {
	case EventCreate:
		if initial {
			c.Kind = KindInitialList
		}
		c.Managers = changedManagers(nil, obj)
	case EventUpdate:
		if old == nil {
			return c
		}
		if old.GetResourceVersion() == obj.GetResourceVersion() {
			c.Kind = KindResync
			return c
		}
		c.Changed = changes(old, obj)
		c.Managers = changedManagers(old, obj)
	}
	return c
}

func changes(old, obj client.Object) ChangeSet {
	var c ChangeSet
	if old.GetGeneration() != obj.GetGeneration() {
		c |= ChangedSpec
	}
	if !maps.Equal(old.GetLabels(), obj.GetLabels()) {
		c |= ChangedLabels
	}
	if !maps.Equal(old.GetAnnotations(), obj.GetAnnotations()) {
		c |= ChangedAnnotations
	}
	if !slices.Equal(old.GetFinalizers(), obj.GetFinalizers()) {
		c |= ChangedFinalizers
	}
	if !ownerRefsEqual(old.GetOwnerReferences(), obj.GetOwnerReferences()) {
		c |= ChangedOwnerRefs
	}
	if old.GetDeletionTimestamp() == nil && obj.GetDeletionTimestamp() != nil {
		c |= ChangedDeleting
	}
	// Without generation the API server gives no way to tell spec from status cheaply.
	if c == 0 && obj.GetGeneration() > 0 {
		c = ChangedStatus
	}
	return c
}

func ownerRefsEqual(a, b []metav1.OwnerReference) bool {
	return slices.EqualFunc(a, b, func(x, y metav1.OwnerReference) bool {
		return x.UID == y.UID && isTrue(x.Controller) == isTrue(y.Controller)
	})
}

func isTrue(b *bool) bool { return b != nil && *b }

// changedManagers lists managers whose managedFields entry is new or has a new timestamp.
// old == nil lists every manager (Create).
func changedManagers(old, obj client.Object) []string {
	var oldFields []metav1.ManagedFieldsEntry
	if old != nil {
		oldFields = old.GetManagedFields()
	}
	var out []string
	for _, n := range obj.GetManagedFields() {
		if slices.ContainsFunc(oldFields, func(o metav1.ManagedFieldsEntry) bool {
			return o.Manager == n.Manager && o.Operation == n.Operation &&
				o.Subresource == n.Subresource && o.Time.Equal(n.Time)
		}) {
			continue
		}
		if !slices.Contains(out, n.Manager) {
			out = append(out, n.Manager)
		}
	}
	return out
}
