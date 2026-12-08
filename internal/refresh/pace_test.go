package refresh

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/mirror"
	"cachequorum/internal/observe"
	"cachequorum/internal/policy"
)

func TestProbeGateFailureCooldownAndClear(t *testing.T) {
	old := probePaceInterval
	probePaceInterval = 40 * time.Millisecond
	t.Cleanup(func() { probePaceInterval = old })

	g := newProbeGate()
	now := time.Now()
	if !g.acquire("hot", "ash", now) {
		t.Fatal("first probe for a pair must be allowed")
	}
	g.record("hot", "ash", now.Add(time.Millisecond), contract.ErrUnavailable)
	if g.acquire("hot", "ash", now.Add(20*time.Millisecond)) {
		t.Fatal("probe inside the 500ms-scale cooldown must be denied")
	}
	if !g.acquire("hot", "ash", now.Add(45*time.Millisecond)) {
		t.Fatal("probe after the cooldown must be allowed")
	}
	// A successful answer clears the cooldown immediately.
	g.record("hot", "ash", now.Add(46*time.Millisecond), nil)
	if !g.acquire("hot", "ash", now.Add(47*time.Millisecond)) {
		t.Fatal("successful probe must clear the failure cooldown")
	}
	// Keys and sources are paced independently.
	if !g.acquire("hot", "birch", now) {
		t.Fatal("other source must be independent")
	}
	if !g.acquire("other", "ash", now) {
		t.Fatal("other key must be independent")
	}
}

func newBallotEngine(t *testing.T, sources []mirror.Source) *Engine {
	t.Helper()
	dir := t.TempDir()
	store, err := disk.Open(filepath.Join(dir, "cache"), 64<<20, 16)
	if err != nil {
		t.Fatal(err)
	}
	// The default quorum of 2 is validated against three configured origins;
	// ballot pacing tests do not run quorum selection.
	pm, err := policy.Open(filepath.Join(dir, "policy.json"), 3, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	e := New(store, pm, sources, observe.NewEvents(64), observe.NewMetrics())
	t.Cleanup(e.Close)
	return e
}

// TestBallotPacesFailedSource verifies the end-to-end ballot behaviour: after a
// failing probe arms the per-(key,source) cooldown, an immediate second
// ballot contacts no origin, and probes resume only after the pace window.
func TestBallotPacesFailedSource(t *testing.T) {
	old := probePaceInterval
	probePaceInterval = 60 * time.Millisecond
	t.Cleanup(func() { probePaceInterval = old })

	var heads [3]atomic.Int64
	servers := make([]*httptest.Server, 0, 3)
	sources := make([]mirror.Source, 0, 3)
	names := []string{"ash", "birch", "cedar"}
	for i, name := range names {
		i := i
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				heads[i].Add(1)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "unavailable"})
		}))
		servers = append(servers, srv)
		t.Cleanup(srv.Close)
		sources = append(sources, mirror.Source{Name: name, Address: srv.URL})
	}
	e := newBallotEngine(t, sources)
	job := &Job{Key: "hot-key", revision: 1}

	first := e.ballot(context.Background(), job)
	for _, v := range first {
		if v.err == nil {
			t.Fatalf("expected all probes to fail, got %+v", v)
		}
	}
	for i := range names {
		if got := heads[i].Load(); got != 1 {
			t.Fatalf("first ballot: %s heads=%d want 1", names[i], got)
		}
	}

	// Immediate second ballot: every source is in cooldown -> no HTTP probes.
	second := e.ballot(context.Background(), job)
	paced := 0
	for _, v := range second {
		if v.err == ErrProbePaced {
			paced++
		}
	}
	if paced != len(sources) {
		t.Fatalf("second ballot paced=%d want %d", paced, len(sources))
	}
	for i := range names {
		if got := heads[i].Load(); got != 1 {
			t.Fatalf("second ballot must not reach origin: %s heads=%d want 1", names[i], got)
		}
	}

	// After the pace window the probes are dispatched again.
	time.Sleep(140 * time.Millisecond)
	third := e.ballot(context.Background(), job)
	for _, v := range third {
		if v.err == ErrProbePaced {
			t.Fatal("third ballot after window should probe")
		}
	}
	for i := range names {
		if got := heads[i].Load(); got != 2 {
			t.Fatalf("third ballot: %s heads=%d want 2", names[i], got)
		}
	}
}

// TestForceJobBypassesPace ensures explicit operator-forced jobs probe even
// while a cooldown is active (the smoke transition relies on this).
func TestForceJobBypassesPace(t *testing.T) {
	old := probePaceInterval
	probePaceInterval = 5 * time.Second
	t.Cleanup(func() { probePaceInterval = old })

	var heads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		heads.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	e := newBallotEngine(t, []mirror.Source{{Name: "ash", Address: srv.URL}})
	job := &Job{Key: "hot-key", revision: 1, paceBypass: false}
	e.ballot(context.Background(), job)
	if heads.Load() != 1 {
		t.Fatalf("first ballot heads=%d", heads.Load())
	}
	// Cooldown armed with a long interval; a normal job is paced...
	e.ballot(context.Background(), job)
	if heads.Load() != 1 {
		t.Fatalf("gated ballot must not probe, heads=%d", heads.Load())
	}
	// ...but a forced job goes through immediately.
	forced := &Job{Key: "hot-key", revision: 1, paceBypass: true}
	e.ballot(context.Background(), forced)
	if heads.Load() != 2 {
		t.Fatalf("forced ballot must bypass pace, heads=%d want 2", heads.Load())
	}
}
