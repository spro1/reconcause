package reconcause

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// plainQueue is a queue without priorities; it notes which add was used.
type plainQueue struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	added []string
}

func (q *plainQueue) Add(reconcile.Request) { q.added = append(q.added, "Add") }
func (q *plainQueue) AddAfter(reconcile.Request, time.Duration) {
	q.added = append(q.added, "AddAfter")
}
func (q *plainQueue) AddRateLimited(reconcile.Request) { q.added = append(q.added, "AddRateLimited") }

// Every event type and every way a handler can enqueue records one cause and still reaches the queue.
func TestHandlerRecordsEveryEventAndAdd(t *testing.T) {
	old := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cfg", Namespace: "ns", ResourceVersion: "1"}}
	obj := old.DeepCopy()
	obj.ResourceVersion, obj.Labels = "2", map[string]string{"a": "b"}
	tr := newTestTracker()
	h := tr.Handler(handler.Funcs{
		UpdateFunc: func(_ context.Context, _ event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(key)
		},
		DeleteFunc: func(_ context.Context, _ event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.AddAfter(key, time.Second)
		},
		GenericFunc: func(_ context.Context, _ event.GenericEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.AddRateLimited(key)
		},
	})
	for _, c := range []struct {
		fire    func(q *plainQueue)
		event   EventType
		changed ChangeSet
		add     string
	}{
		{func(q *plainQueue) {
			h.Update(context.Background(), event.UpdateEvent{ObjectOld: old, ObjectNew: obj}, q)
		}, EventUpdate, ChangedLabels, "Add"},
		{func(q *plainQueue) { h.Delete(context.Background(), event.DeleteEvent{Object: obj}, q) }, EventDelete, 0, "AddAfter"},
		{func(q *plainQueue) { h.Generic(context.Background(), event.GenericEvent{Object: obj}, q) }, EventGeneric, 0, "AddRateLimited"},
	} {
		q := &plainQueue{}
		c.fire(q)
		got, _ := tr.store.take(key, time.Now())
		if len(got) != 1 || got[0].Kind != KindEvent || got[0].Event != c.event || got[0].Changed != c.changed || got[0].Object.Name != "cfg" {
			t.Errorf("%s: causes %+v", c.event, got)
		}
		if len(q.added) != 1 || q.added[0] != c.add {
			t.Errorf("%s: queue got %v, want %s", c.event, q.added, c.add)
		}
	}
}
