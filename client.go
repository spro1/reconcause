package reconcause

import (
	"context"
	"sync"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
)

// Client wraps c so writes made inside a tracked Reconcile are remembered; the events
// they produce are then marked Self. Optional: without it, Options.FieldManager is used as a guess.
// Apply (server-side apply configurations) is not recorded.
func (t *TypedTracker[R]) Client(c client.Client) client.Client {
	if t.opts.Disabled {
		return c
	}
	return &selfClient{Client: c, w: t.self}
}

type selfClient struct {
	client.Client
	w *selfWrites
}

func (c *selfClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return c.w.note(ctx, obj, c.Client.Create(ctx, obj, opts...))
}

func (c *selfClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return c.w.note(ctx, obj, c.Client.Update(ctx, obj, opts...))
}

func (c *selfClient) Patch(ctx context.Context, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
	return c.w.note(ctx, obj, c.Client.Patch(ctx, obj, p, opts...))
}

func (c *selfClient) Status() client.SubResourceWriter {
	return &selfStatus{SubResourceWriter: c.Client.Status(), w: c.w}
}

type selfStatus struct {
	client.SubResourceWriter
	w *selfWrites
}

func (s *selfStatus) Create(ctx context.Context, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
	return s.w.note(ctx, obj, s.SubResourceWriter.Create(ctx, obj, sub, opts...))
}

func (s *selfStatus) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	return s.w.note(ctx, obj, s.SubResourceWriter.Update(ctx, obj, opts...))
}

func (s *selfStatus) Patch(ctx context.Context, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
	return s.w.note(ctx, obj, s.SubResourceWriter.Patch(ctx, obj, p, opts...))
}

type writeKey struct {
	uid types.UID
	rv  string
}

// selfWrites remembers the last n writes, evicting in insertion order.
type selfWrites struct {
	mu   sync.Mutex
	m    map[writeKey]types.UID // -> reconcileID
	ring []writeKey
	next int
}

func newSelfWrites(n int) *selfWrites {
	return &selfWrites{m: make(map[writeKey]types.UID, n), ring: make([]writeKey, n)}
}

// note records a successful write made inside a Reconcile and returns err unchanged.
func (w *selfWrites) note(ctx context.Context, obj client.Object, err error) error {
	if err != nil {
		return err
	}
	id := controller.ReconcileIDFromContext(ctx)
	if id == "" || obj.GetResourceVersion() == "" {
		return nil
	}
	w.add(writeKey{obj.GetUID(), obj.GetResourceVersion()}, id)
	return nil
}

func (w *selfWrites) add(k writeKey, id types.UID) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.m[k]; !ok {
		delete(w.m, w.ring[w.next])
		w.ring[w.next] = k
		w.next = (w.next + 1) % len(w.ring)
	}
	w.m[k] = id
}

func (w *selfWrites) lookup(uid types.UID, rv string) (types.UID, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	id, ok := w.m[writeKey{uid, rv}]
	return id, ok
}
