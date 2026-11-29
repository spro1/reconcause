package reconcause

import (
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

type entry struct {
	causes  []Cause
	pending *Cause    // cause recorded from the previous Reconcile's result
	due     time.Time // when pending fires; zero when only the rate limiter knows
	dropped int
	chain   []link    // recent runs of this key, newest last
	touched time.Time // last Reconcile (or pending due); events do not refresh it
}

// link is one past Reconcile: how many self-triggered runs led to it, and when that chain began.
type link struct {
	id    types.UID
	depth int
	start time.Time
}

const chainMemory = 8

// store holds causes per request key with hard limits, so it can stay on in production.
// An entry expires TTL after its last Reconcile, so keys nobody reconciles (a standby
// replica with warmup, a key filtered out downstream) do not grow forever.
// shortcut: one mutex for all keys, shard by key hash if benchmarks show contention.
type store[R comparable] struct {
	mu        sync.Mutex
	keys      map[R]*entry
	maxCauses int
	maxKeys   int
	ttl       time.Duration
	lastSweep time.Time
	onDrop    func(reason string)
}

func newStore[R comparable](maxCauses, maxKeys int, ttl time.Duration, onDrop func(string)) *store[R] {
	return &store[R]{keys: map[R]*entry{}, maxCauses: maxCauses, maxKeys: maxKeys, ttl: ttl, onDrop: onDrop}
}

// get returns the entry for key, creating it. nil when the key limit is reached. Caller holds mu.
func (s *store[R]) get(key R, now time.Time) *entry {
	s.sweep(now)
	e := s.keys[key]
	if e == nil {
		if len(s.keys) >= s.maxKeys {
			s.onDrop("max_keys")
			return nil
		}
		e = &entry{touched: now}
		s.keys[key] = e
	}
	return e
}

// sweep drops expired entries, at most every TTL/2, so no goroutine is needed. Caller holds mu.
func (s *store[R]) sweep(now time.Time) {
	if now.Sub(s.lastSweep) <= s.ttl/2 {
		return
	}
	s.lastSweep = now
	for k, e := range s.keys {
		if now.Sub(e.touched) > s.ttl {
			if len(e.causes) > 0 { // still queued: the key waited longer than TTL
				s.onDrop("ttl")
			}
			delete(s.keys, k)
		}
	}
}

func (s *store[R]) add(key R, c Cause) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.get(key, c.At)
	if e == nil {
		return
	}
	if len(e.causes) >= s.maxCauses {
		e.causes = slices.Delete(e.causes, 0, 1)
		e.dropped++
		s.onDrop("max_causes")
	}
	e.causes = append(e.causes, c)
}

// setPending records the cause the next Reconcile gets from this one's result.
// The queue keeps one item per key, so a newer result replaces the older one.
func (s *store[R]) setPending(key R, c Cause, due time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.get(key, c.At)
	if e == nil {
		return
	}
	e.pending, e.due = &c, due
	// Keep the entry until the requeue can fire. A rate-limited retry's delay is unknown
	// (up to 1000s by default), so give it one more TTL.
	if due.IsZero() {
		due = c.At.Add(s.ttl)
	}
	e.touched = maxTime(e.touched, due)
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// take removes and returns the causes for key: the pending one first, then events in arrival order.
//
// The priority queue (default since controller-runtime v0.23) merges a pending
// requeue with any event for the same key, so the next Reconcile always consumes it.
// It is listed only when it is due or nothing else explains the run.
// shortcut: with the legacy queue a RequeueAfter timer still fires after an earlier
// event-driven run and shows as Unknown; track AddWithOpts in a queue wrapper if that matters.
func (s *store[R]) take(key R, now time.Time) (causes []Cause, dropped int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.keys[key]
	if e == nil {
		return nil, 0
	}
	causes, dropped = e.causes, e.dropped
	e.causes, e.dropped = nil, 0
	e.touched = maxTime(e.touched, now)
	if p := e.pending; p != nil {
		e.pending = nil
		if len(causes) == 0 || (!e.due.IsZero() && !now.Before(e.due)) {
			causes = append([]Cause{*p}, causes...)
		}
	}
	return causes, dropped
}

// selfDepth records run id and returns its self-trigger depth: 0 unless every cause
// is self-triggered, else 1 + the deepest run that made those writes. Two echoes of
// one run's writes both get depth 1; only a self-triggered run that writes again goes deeper.
// A chain older than window starts over, so slow periodic writes are not a loop.
func (s *store[R]) selfDepth(key R, id types.UID, causes []Cause, selfOnly bool, now time.Time, window time.Duration) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.get(key, now)
	if e == nil {
		return 0
	}
	l := link{id: id, start: now}
	if selfOnly {
		l.depth = 1
		for _, c := range causes {
			for i, p := range e.chain {
				// A guessed self cause has no writer ID; the previous run of this key is the best guess.
				parent := p.id == c.SelfReconcileID && c.SelfReconcileID != "" ||
					c.SelfGuess && i == len(e.chain)-1
				if parent && p.depth+1 > l.depth && now.Sub(p.start) <= window {
					l.depth, l.start = p.depth+1, p.start
				}
			}
		}
	}
	e.chain = append(e.chain, l)
	if len(e.chain) > chainMemory {
		e.chain = slices.Delete(e.chain, 0, 1)
	}
	return l.depth
}
