// Package reconcause tells a controller-runtime Reconciler why it was called.
//
// Causes are for observation only: logs, metrics and test assertions.
// Do not branch reconcile logic on them; reconcile must stay level-triggered.
package reconcause

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// Kind is what put the request in the queue.
type Kind string

const (
	KindEvent        Kind = "Event"
	KindInitialList  Kind = "InitialList"
	KindResync       Kind = "Resync"
	KindRequeue      Kind = "Requeue"
	KindRequeueAfter Kind = "RequeueAfter"
	KindErrorRetry   Kind = "ErrorRetry"
	KindUnknown      Kind = "Unknown"
)

// EventType is the informer event behind a cause. Empty for non-event kinds.
type EventType string

const (
	EventCreate  EventType = "Create"
	EventUpdate  EventType = "Update"
	EventDelete  EventType = "Delete"
	EventGeneric EventType = "Generic"
)

// ChangeSet is the parts of an object an Update changed. Zero means unknown.
type ChangeSet uint16

const (
	ChangedSpec ChangeSet = 1 << iota
	ChangedStatus
	ChangedLabels
	ChangedAnnotations
	ChangedFinalizers
	ChangedOwnerRefs
	ChangedDeleting
)

var changeNames = [...]string{"spec", "status", "labels", "annotations", "finalizers", "ownerRefs", "deleting"}

// String joins the changed parts with "+", e.g. "labels+annotations".
func (c ChangeSet) String() string {
	var parts []string
	for i, n := range changeNames {
		if c&(1<<i) != 0 {
			parts = append(parts, n)
		}
	}
	return strings.Join(parts, "+")
}

// Cause is one reason a Reconcile ran.
type Cause struct {
	Kind    Kind
	Source  schema.GroupVersionKind // kind of the object behind the event
	Object  types.NamespacedName    // the object behind the event, not the reconciled key
	Event   EventType
	Changed ChangeSet
	// Managers are the managedFields managers whose entries changed.
	Managers []string
	// Self is true when this controller's own write produced the event.
	Self bool
	// SelfGuess is true when Self was inferred from Options.FieldManager, not from a recorded write.
	SelfGuess       bool
	SelfReconcileID types.UID
	After           time.Duration // for RequeueAfter
	At              time.Time

	uid types.UID
	rv  string
}

func (c Cause) String() string {
	if c.Kind != KindEvent && c.Kind != KindInitialList && c.Kind != KindResync {
		if c.Kind == KindRequeueAfter {
			return fmt.Sprintf("RequeueAfter %s", c.After)
		}
		return string(c.Kind)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s/%s", c.Source.Kind, c.Object.Name)
	if c.Kind == KindEvent {
		b.WriteString(" " + string(c.Event))
	} else {
		b.WriteString(" " + string(c.Kind))
	}
	if c.Changed != 0 {
		b.WriteString(" " + c.Changed.String())
	}
	if len(c.Managers) > 0 {
		b.WriteString(" by=" + strings.Join(c.Managers, ","))
	}
	if c.Self {
		b.WriteString(" self=true")
		if c.SelfGuess {
			b.WriteString("(guess)")
		} else if c.SelfReconcileID != "" {
			fmt.Fprintf(&b, " (reconcileID %s)", c.SelfReconcileID)
		}
	}
	return b.String()
}

type ctxKey struct{}

// From returns the causes of the current Reconcile, or nil outside a tracked Reconcile.
func From(ctx context.Context) []Cause {
	c, _ := ctx.Value(ctxKey{}).([]Cause)
	return c
}
