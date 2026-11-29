package reconcause

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"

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
	fm := (&client.CreateOptions{}).ApplyOptions(opts).FieldManager
	err := c.Client.Create(ctx, obj, opts...)
	if err == nil && fm == "" {
		c.w.learn(obj)
	}
	return c.w.note(ctx, obj, created, fm, err)
}

func (c *selfClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	rv, fm := obj.GetResourceVersion(), (&client.UpdateOptions{}).ApplyOptions(opts).FieldManager
	return c.w.note(ctx, obj, rv, fm, c.Client.Update(ctx, obj, opts...))
}

func (c *selfClient) Patch(ctx context.Context, obj client.Object, p client.Patch, opts ...client.PatchOption) error {
	rv, fm := obj.GetResourceVersion(), (&client.PatchOptions{}).ApplyOptions(opts).FieldManager
	return c.w.note(ctx, obj, rv, fm, c.Client.Patch(ctx, obj, p, opts...))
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
	rv, fm := obj.GetResourceVersion(), (&client.SubResourceCreateOptions{}).ApplyOptions(opts).FieldManager
	return s.w.note(ctx, obj, rv, fm, s.SubResourceClient.Create(ctx, obj, sub, opts...))
}

func (s *selfSub) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	rv, fm := obj.GetResourceVersion(), (&client.SubResourceUpdateOptions{}).ApplyOptions(opts).FieldManager
	return s.w.note(ctx, obj, rv, fm, s.SubResourceClient.Update(ctx, obj, opts...))
}

func (s *selfSub) Patch(ctx context.Context, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
	rv, fm := obj.GetResourceVersion(), (&client.SubResourcePatchOptions{}).ApplyOptions(opts).FieldManager
	return s.w.note(ctx, obj, rv, fm, s.SubResourceClient.Patch(ctx, obj, p, opts...))
}

type writeKey struct {
	uid types.UID
	rv  string
}

// write is one remembered write: the Reconcile that made it and the field manager it used
// ("" when not known at write time).
type write struct {
	id      types.UID
	manager string
}

// selfWrites remembers the last n writes, evicting in insertion order.
type selfWrites struct {
	idFrom func(context.Context) types.UID // controller.ReconcileIDFromContext; replaced in tests
	// fieldManager is Options.FieldManager; learned is the manager seen on our own Create
	// responses, for clients that leave the field manager to the API server.
	fieldManager string
	learned      atomic.Pointer[string]

	mu   sync.Mutex
	m    map[writeKey]write
	ring []writeKey
	next int
}

func newSelfWrites(n int, fieldManager string) *selfWrites {
	return &selfWrites{idFrom: controller.ReconcileIDFromContext, fieldManager: fieldManager,
		m: make(map[writeKey]write, n), ring: make([]writeKey, n)}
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
// A Patch without optimistic lock on a stale object can still come back with another writer's
// resourceVersion; isSelf catches that through the field manager.
func (w *selfWrites) note(ctx context.Context, obj client.Object, rvBefore, manager string, err error) error {
	if err != nil {
		return err
	}
	id := w.idFrom(ctx)
	rv := obj.GetResourceVersion()
	if id == "" || rv == "" || rvBefore == "" || rv == rvBefore {
		return nil
	}
	w.add(writeKey{obj.GetUID(), rv}, write{id: id, manager: manager})
	return nil
}

// learn remembers the field manager of an object this controller just created, when the
// response names exactly one. That is the API server's default name for this client.
func (w *selfWrites) learn(obj client.Object) {
	var name string
	for _, f := range obj.GetManagedFields() {
		if name != "" && f.Manager != name {
			return
		}
		name = f.Manager
	}
	if name != "" && w.learned.Load() == nil {
		w.learned.Store(&name)
	}
}

// manager is the best known field manager name for this controller's writes.
func (w *selfWrites) manager(recorded string) string {
	if recorded != "" {
		return recorded
	}
	if w.fieldManager != "" {
		return w.fieldManager
	}
	if l := w.learned.Load(); l != nil {
		return *l
	}
	return ""
}

func (w *selfWrites) add(k writeKey, v write) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.m[k]; !ok {
		delete(w.m, w.ring[w.next])
		w.ring[w.next] = k
		w.next = (w.next + 1) % len(w.ring)
	}
	w.m[k] = v
}

// isSelf reports whether the event (uid, rv) changed by managers is this controller's write,
// and which Reconcile made it.
//
// A matching resourceVersion is not enough: an unlocked no-op Patch returns the resourceVersion
// of whoever wrote last. That write's event names its own manager, so when the event lists
// managers and ours is not among them, it is not ours. When the event lists none (managedFields
// times have 1s resolution, so a repeat write within the same second shows no change) or our
// manager is unknown, the match is trusted.
func (w *selfWrites) isSelf(uid types.UID, rv string, managers []string) (types.UID, bool) {
	w.mu.Lock()
	v, ok := w.m[writeKey{uid, rv}]
	w.mu.Unlock()
	if !ok {
		return "", false
	}
	if m := w.manager(v.manager); m != "" && len(managers) > 0 && !slices.Contains(managers, m) {
		return "", false
	}
	return v.id, true
}
