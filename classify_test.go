package reconcause

import (
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func cm(mut func(*corev1.ConfigMap)) *corev1.ConfigMap {
	o := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: "x", Namespace: "ns", UID: "u1", ResourceVersion: "1", Generation: 1,
		Labels: map[string]string{"a": "1"},
	}}
	if mut != nil {
		mut(o)
	}
	return o
}

func TestClassify(t *testing.T) {
	ctrl := true
	now := metav1.Now()
	t1, t2 := metav1.NewTime(time.Unix(100, 0)), metav1.NewTime(time.Unix(200, 0))
	bump := func(f func(*corev1.ConfigMap)) func(*corev1.ConfigMap) {
		return func(o *corev1.ConfigMap) {
			o.ResourceVersion = "2"
			if f != nil {
				f(o)
			}
		}
	}
	tests := []struct {
		name     string
		et       EventType
		old, new client.Object
		initial  bool
		kind     Kind
		changed  ChangeSet
		managers []string
	}{
		{name: "initial list", et: EventCreate, new: cm(nil), initial: true, kind: KindInitialList},
		{name: "create", et: EventCreate, new: cm(nil), kind: KindEvent},
		{name: "resync", et: EventUpdate, old: cm(nil), new: cm(nil), kind: KindResync},
		{name: "spec", et: EventUpdate, old: cm(nil), new: cm(bump(func(o *corev1.ConfigMap) { o.Generation = 2 })), kind: KindEvent, changed: ChangedSpec},
		{name: "status", et: EventUpdate, old: cm(nil), new: cm(bump(nil)), kind: KindEvent, changed: ChangedStatus},
		{name: "no generation", et: EventUpdate, old: cm(func(o *corev1.ConfigMap) { o.Generation = 0 }),
			new: cm(bump(func(o *corev1.ConfigMap) { o.Generation = 0 })), kind: KindEvent},
		{name: "labels and annotations", et: EventUpdate, old: cm(nil), new: cm(bump(func(o *corev1.ConfigMap) {
			o.Labels = map[string]string{"a": "2"}
			o.Annotations = map[string]string{"b": "1"}
		})), kind: KindEvent, changed: ChangedLabels | ChangedAnnotations},
		{name: "finalizers", et: EventUpdate, old: cm(nil), new: cm(bump(func(o *corev1.ConfigMap) { o.Finalizers = []string{"f"} })), kind: KindEvent, changed: ChangedFinalizers},
		{name: "owner refs", et: EventUpdate, old: cm(nil), new: cm(bump(func(o *corev1.ConfigMap) {
			o.OwnerReferences = []metav1.OwnerReference{{UID: "p", Controller: &ctrl}}
		})), kind: KindEvent, changed: ChangedOwnerRefs},
		{name: "deleting", et: EventUpdate, old: cm(nil), new: cm(bump(func(o *corev1.ConfigMap) { o.DeletionTimestamp = &now })), kind: KindEvent, changed: ChangedDeleting},
		{name: "delete", et: EventDelete, new: cm(nil), kind: KindEvent},
		{name: "managers", et: EventUpdate,
			old: cm(func(o *corev1.ConfigMap) {
				o.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "kubectl", Operation: "Update", Time: &t1}, {Manager: "op", Operation: "Update", Time: &t1}}
			}),
			new: cm(bump(func(o *corev1.ConfigMap) {
				o.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "kubectl", Operation: "Update", Time: &t1}, {Manager: "op", Operation: "Update", Time: &t2}, {Manager: "kcm", Operation: "Update", Subresource: "status", Time: &t2}}
			})),
			kind: KindEvent, changed: ChangedStatus, managers: []string{"op", "kcm"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := classify(tt.et, tt.old, tt.new, tt.initial)
			if c.Kind != tt.kind || c.Changed != tt.changed || !slices.Equal(c.Managers, tt.managers) {
				t.Errorf("got kind=%s changed=%q managers=%v, want kind=%s changed=%q managers=%v",
					c.Kind, c.Changed, c.Managers, tt.kind, tt.changed, tt.managers)
			}
			if c.Object.Name != "x" || c.uid != "u1" {
				t.Errorf("object not filled: %+v", c)
			}
		})
	}
}

func TestChangeSetString(t *testing.T) {
	if got := (ChangedLabels | ChangedAnnotations).String(); got != "labels+annotations" {
		t.Fatal(got)
	}
	if got := ChangeSet(0).String(); got != "" {
		t.Fatal(got)
	}
}

func BenchmarkClassifyStatusUpdate(b *testing.B) {
	t1 := metav1.NewTime(time.Unix(100, 0))
	old := cm(func(o *corev1.ConfigMap) {
		o.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "op", Operation: "Update", Time: &t1}}
	})
	obj := cm(func(o *corev1.ConfigMap) {
		o.ResourceVersion = "2"
		o.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "op", Operation: "Update", Time: &t1}}
	})
	b.ReportAllocs()
	for b.Loop() {
		classify(EventUpdate, old, obj, false)
	}
}
