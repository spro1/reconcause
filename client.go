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
// Only writes provably made by this call are recorded: Create, and Update or Patch of an object
// that carries a resourceVersion. Not recorded: writes without one (server-side apply,
// unconditional updates), Apply configurations, and Delete (the response is not decoded into obj);
// set Options.FieldManager to cover them. The returned client does not implement client.WithWatch.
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
	return c.w.note(ctx, obj, created, c.Client.Create(ctx, obj, opts...))
}

func (c *selfClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	rv := obj.GetResourceVersion()
	return c.w.note(ctx, obj, rv, c.Client.Update(ctx, obj, opts...))
}

func (c *selfClient) Patch(ctx context.Context, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
	rv := obj.GetResourceVersion()
	return c.w.note(ctx, obj, rv, c.Client.Patch(ctx, obj, p, opts...))
}

func (c *selfClient) Status() client.SubResourceWriter {
	return &selfSub{SubResourceClient: c.Client.SubResource("status"), w: c.w}
}

func (c *selfClient) SubResource(name string) client.SubResourceClient {
	return &selfSub{SubResourceClient: c.Client.SubResource(name), w: c.w}
}

type selfSub struct {
	client.SubResourceClient
	w *selfWrites
}

func (s *selfSub) Create(ctx context.Context, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
	rv := obj.GetResourceVersion()
	return s.w.note(ctx, obj, rv, s.SubResourceClient.Create(ctx, obj, sub, opts...))
}

func (s *selfSub) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	rv := obj.GetResourceVersion()
	return s.w.note(ctx, obj, rv, s.SubResourceClient.Update(ctx, obj, opts...))
}

func (s *selfSub) Patch(ctx context.Context, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
	rv := obj.GetResourceVersion()
	return s.w.note(ctx, obj, rv, s.SubResourceClient.Patch(ctx, obj, p, opts...))
}

type writeKey struct {
	uid types.UID
	rv  string
}

// selfWrites remembers the last n writes, evicting in insertion order.
type selfWrites struct {
	idFrom func(context.Context) types.UID // controller.ReconcileIDFromContext; replaced in tests

	mu   sync.Mutex
	m    map[writeKey]types.UID // -> reconcileID
	ring []writeKey
	next int
}

func newSelfWrites(n int) *selfWrites {
	return &selfWrites{idFrom: controller.ReconcileIDFromContext, m: make(map[writeKey]types.UID, n), ring: make([]writeKey, n)}
}

// created is passed as rvBefore by Create, whose result is always this call's write.
const created = "\x00create"

// note records a successful write made inside a Reconcile and returns err unchanged.
//
// A write that changed nothing returns the current resourceVersion, which belongs to
// whoever wrote last; recording it would mark their event as ours. So a write is recorded
// only when it returned a new resourceVersion relative to a known base: Create, or an
// Update/Patch of an object carrying a resourceVersion. Without a base (server-side apply,
// unconditional writes) a no-op is indistinguishable from a real write, so nothing is recorded.
// shortcut: a Patch without optimistic lock on a stale object can still record another
// writer's resourceVersion if it was a no-op; check managedFields if that shows up in practice.
func (w *selfWrites) note(ctx context.Context, obj client.Object, rvBefore string, err error) error {
	if err != nil {
		return err
	}
	id := w.idFrom(ctx)
	rv := obj.GetResourceVersion()
	if id == "" || rv == "" || rvBefore == "" || rv == rvBefore {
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
