// Package reconcausetest asserts how often a controller reconciles in envtest or fake-client tests,
// so regressions like "every status write costs one more reconcile" fail in CI.
package reconcausetest

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spro1/reconcause"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// Run is one Reconcile call.
type Run struct {
	At time.Time
	reconcause.Record
}

// Recorder collects every tracked Reconcile. Create it before starting the manager.
type Recorder struct {
	// Quiet is how long no Reconcile must run for a key to count as settled. Default 500ms.
	Quiet time.Duration
	// IgnoreRequeueAfter excludes runs caused only by RequeueAfter from EventuallySettled,
	// for controllers that poll forever.
	IgnoreRequeueAfter bool
	// IgnoreRetries excludes runs whose causes are only ErrorRetry, Requeue or Unknown from
	// ExpectReconciles. A stale cache read makes writes conflict now and then; the retry that
	// follows is normal controller behavior, not what a reconcile budget is meant to catch.
	IgnoreRetries bool

	mu   sync.Mutex
	runs map[reconcile.Request][]Run
}

func NewRecorder(tr *reconcause.Tracker) *Recorder {
	r := &Recorder{Quiet: 500 * time.Millisecond, runs: map[reconcile.Request][]Run{}}
	tr.Subscribe(func(req reconcile.Request, rec reconcause.Record) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.runs[req] = append(r.runs[req], Run{At: time.Now(), Record: rec})
	})
	return r
}

// Runs returns a copy of the runs recorded for key.
func (r *Recorder) Runs(key reconcile.Request) []Run {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Run(nil), r.runs[key]...)
}

// Reset forgets the runs for key, to count only what a following action causes.
func (r *Recorder) Reset(key reconcile.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.runs, key)
}

// EventuallySettled waits until key has reconciled at least once and then stayed quiet for Quiet.
func (r *Recorder) EventuallySettled(t testing.TB, key reconcile.Request, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		last, ok := r.lastActive(key)
		if ok && time.Since(last) >= r.Quiet {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s not settled within %s:\n%s", key, timeout, r.describe(key))
		}
		time.Sleep(r.Quiet / 10)
	}
}

func (r *Recorder) lastActive(key reconcile.Request) (time.Time, bool) {
	runs := r.Runs(key)
	for i := len(runs) - 1; i >= 0; i-- {
		if !r.IgnoreRequeueAfter || !onlyKind(runs[i].Causes, reconcause.KindRequeueAfter) {
			return runs[i].At, true
		}
	}
	return time.Time{}, false
}

// Bound is a limit on a reconcile count.
type Bound struct {
	ok   func(int) bool
	desc string
}

func AtMost(n int) Bound {
	return Bound{func(c int) bool { return c <= n }, fmt.Sprintf("at most %d", n)}
}
func Exactly(n int) Bound {
	return Bound{func(c int) bool { return c == n }, fmt.Sprintf("exactly %d", n)}
}

// ExpectReconciles checks the number of runs recorded for key.
func (r *Recorder) ExpectReconciles(t testing.TB, key reconcile.Request, b Bound) {
	t.Helper()
	n := 0
	for _, run := range r.Runs(key) {
		if !r.IgnoreRetries || !onlyKind(run.Causes, reconcause.KindErrorRetry, reconcause.KindRequeue, reconcause.KindUnknown) {
			n++
		}
	}
	if !b.ok(n) {
		t.Errorf("%s reconciled %d times, want %s:\n%s", key, n, b.desc, r.describe(key))
	}
}

// ExpectNoSelfLoop fails when a Reconcile triggered only by the controller's own writes
// wrote again and so triggered another one (Record.SelfDepth >= 2). A single echo of a
// status write is normal and passes.
func (r *Recorder) ExpectNoSelfLoop(t testing.TB, key reconcile.Request) {
	t.Helper()
	for _, run := range r.Runs(key) {
		if run.SelfDepth >= 2 {
			t.Errorf("%s: self-triggered reconcile loop:\n%s", key, r.describe(key))
			return
		}
	}
}

// onlyKind reports whether every cause has one of kinds.
func onlyKind(cs []reconcause.Cause, kinds ...reconcause.Kind) bool {
	for _, c := range cs {
		if !slices.Contains(kinds, c.Kind) {
			return false
		}
	}
	return len(cs) > 0
}

func (r *Recorder) describe(key reconcile.Request) string {
	var b strings.Builder
	for i, run := range r.Runs(key) {
		parts := make([]string, len(run.Causes))
		for j, c := range run.Causes {
			parts[j] = c.String()
		}
		fmt.Fprintf(&b, "  run %d at %s id=%s selfDepth=%d: %s\n", i+1, run.At.Format("15:04:05.000"),
			run.ReconcileID, run.SelfDepth, strings.Join(parts, "; "))
	}
	return b.String()
}
