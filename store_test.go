package reconcause

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

func testStore(maxCauses, maxKeys int, ttl time.Duration) (*store[string], map[string]int) {
	drops := map[string]int{}
	return newStore[string](maxCauses, maxKeys, ttl, func(r string) { drops[r]++ }), drops
}

func TestStoreLimits(t *testing.T) {
	s, drops := testStore(2, 1, time.Hour)
	now := time.Now()
	for i := range 3 {
		s.add("a", Cause{Kind: KindEvent, After: time.Duration(i), At: now})
	}
	s.add("b", Cause{Kind: KindEvent, At: now})
	if drops["max_causes"] != 1 || drops["max_keys"] != 1 {
		t.Fatalf("drops = %v", drops)
	}
	got, dropped := s.take("a", now)
	if len(got) != 2 || got[0].After != 1 || dropped != 1 {
		t.Fatalf("got %+v dropped %d, want the two newest and 1 dropped", got, dropped)
	}
	if got, _ := s.take("a", now); len(got) != 0 {
		t.Fatalf("take must empty the key, got %v", got)
	}
}

func TestStoreTTL(t *testing.T) {
	s, _ := testStore(4, 10, time.Minute)
	t0 := time.Now()
	s.add("old", Cause{At: t0})
	s.add("new", Cause{At: t0.Add(2 * time.Minute)}) // triggers a sweep
	if _, ok := s.keys["old"]; ok {
		t.Fatal("expired key not swept")
	}
	if _, ok := s.keys["new"]; !ok {
		t.Fatal("fresh key swept")
	}
}

func TestStoreTTLCountsFromLastReconcile(t *testing.T) {
	s, _ := testStore(4, 10, time.Minute)
	t0 := time.Now()
	s.add("never-reconciled", Cause{At: t0})
	s.add("reconciled", Cause{At: t0})
	for i := 1; i <= 4; i++ { // events keep coming, but only one key is reconciled
		now := t0.Add(time.Duration(i) * 20 * time.Second)
		s.add("never-reconciled", Cause{At: now})
		s.take("reconciled", now)
	}
	s.add("other", Cause{At: t0.Add(100 * time.Second)}) // sweep
	// The entry was swept once its age passed TTL; later events start a fresh one.
	if e := s.keys["never-reconciled"]; e != nil && !e.causes[0].At.After(t0.Add(time.Minute)) {
		t.Fatalf("events alone kept the entry alive: oldest cause at +%s", e.causes[0].At.Sub(t0))
	}
	if _, ok := s.keys["reconciled"]; !ok {
		t.Fatal("recently reconciled entry swept")
	}
}

func TestStoreUnknownDueOutlivesTTL(t *testing.T) {
	s, _ := testStore(4, 10, time.Minute)
	t0 := time.Now()
	s.setPending("k", Cause{Kind: KindErrorRetry, At: t0}, time.Time{})
	s.add("other", Cause{At: t0.Add(90 * time.Second)}) // sweep after one TTL
	if got, _ := s.take("k", t0.Add(90*time.Second)); len(got) != 1 {
		t.Fatal("rate-limited retry cause expired before a long backoff could fire")
	}
}

func TestStorePending(t *testing.T) {
	t0 := time.Now()
	ev := Cause{Kind: KindEvent, At: t0}

	cases := []struct {
		name   string
		due    time.Time
		events bool
		takeAt time.Time
		want   []Kind
	}{
		{"timer fired", t0.Add(time.Second), false, t0.Add(time.Second), []Kind{KindRequeueAfter}},
		{"due with events", t0.Add(time.Second), true, t0.Add(2 * time.Second), []Kind{KindRequeueAfter, KindEvent}},
		{"event before due merges it away", t0.Add(time.Minute), true, t0.Add(time.Second), []Kind{KindEvent}},
		{"unknown due, nothing else", time.Time{}, false, t0, []Kind{KindRequeueAfter}},
		{"unknown due, events", time.Time{}, true, t0, []Kind{KindEvent}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := testStore(4, 10, time.Hour)
			s.setPending("k", Cause{Kind: KindRequeueAfter, At: t0}, tc.due)
			if tc.events {
				s.add("k", ev)
			}
			got, _ := s.take("k", tc.takeAt)
			var kinds []Kind
			for _, c := range got {
				kinds = append(kinds, c.Kind)
			}
			if len(kinds) != len(tc.want) || (len(kinds) > 0 && kinds[0] != tc.want[0]) {
				t.Fatalf("got %v want %v", kinds, tc.want)
			}
			if again, _ := s.take("k", tc.takeAt.Add(time.Hour)); len(again) != 0 {
				t.Fatalf("pending must be consumed by the first take, got %v", again)
			}
		})
	}
}

func TestStoreSelfDepth(t *testing.T) {
	s, _ := testStore(4, 10, time.Hour)
	t0 := time.Now()
	self := func(parent types.UID) []Cause { return []Cause{{Self: true, SelfReconcileID: parent}} }

	if d := s.selfDepth("k", "r1", nil, false, t0, time.Minute); d != 0 {
		t.Fatalf("event run depth %d", d)
	}
	// two separate echoes of r1's writes are not a loop
	if a, b := s.selfDepth("k", "r2", self("r1"), true, t0, time.Minute), s.selfDepth("k", "r3", self("r1"), true, t0, time.Minute); a != 1 || b != 1 {
		t.Fatalf("echo depths %d %d, want 1 1", a, b)
	}
	if d := s.selfDepth("k", "r4", self("r3"), true, t0, time.Minute); d != 2 {
		t.Fatalf("chained depth %d, want 2", d)
	}
	if d := s.selfDepth("k", "r5", self("r4"), true, t0.Add(2*time.Minute), time.Minute); d != 1 {
		t.Fatalf("chain outside window: depth %d, want 1", d)
	}

	// FieldManager guesses carry no writer ID and chain to the previous run of the key.
	g, _ := testStore(4, 10, time.Hour)
	guess := []Cause{{Self: true, SelfGuess: true}}
	g.selfDepth("k", "a", nil, false, t0, time.Minute)
	for want := 1; want <= 3; want++ {
		if d := g.selfDepth("k", types.UID(fmt.Sprint(want)), guess, true, t0, time.Minute); d != want {
			t.Fatalf("guessed chain depth %d, want %d", d, want)
		}
	}
}

func TestStoreConcurrent(t *testing.T) {
	s := newStore[int](16, 1000, time.Hour, func(string) {})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 1000 {
				k := (g*1000 + i) % 50
				s.add(k, Cause{At: time.Now()})
				s.take(k, time.Now())
				s.selfDepth(k, "id", nil, i%2 == 0, time.Now(), time.Minute)
			}
		})
	}
	wg.Wait()
}

func BenchmarkStoreAdd(b *testing.B) {
	s := newStore[string](16, 100_000, time.Hour, func(string) {})
	c := Cause{At: time.Now()}
	s.add("k", c)
	b.ReportAllocs()
	for b.Loop() {
		s.add("k", c)
		if len(s.keys["k"].causes) == 16 {
			s.keys["k"].causes = s.keys["k"].causes[:0]
		}
	}
}
