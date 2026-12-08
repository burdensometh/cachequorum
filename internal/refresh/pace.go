package refresh

import (
	"errors"
	"sync"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/mirror"
)

// probePaceInterval is the minimum spacing between real origin probes for the
// same hot key and the same mirror. While a mirror is unreachable a hot key
// must not turn every read into an origin storm: at most one probe may reach a
// given (key, source) pair inside any rolling 500ms window.
var probePaceInterval = 500 * time.Millisecond

// paceEntryLimit bounds the gate's bookkeeping when many distinct keys are
// refreshed over a long process lifetime.
const paceEntryLimit = 64 * 1024

// ErrProbePaced marks a vote that was not sent because the per-key/source
// probe pace window had not elapsed. It is an internal placeholder, never a
// real origin outcome.
var ErrProbePaced = errors.New("probe suppressed by the 500ms per-key-source pace limit")

// sourcePace tracks the failure cooldown of one (key, source) pair.
type sourcePace struct {
	failed      bool
	nextProbeAt time.Time
}

// probeGate enforces the rolling 500ms probe cap separately for every
// (key, source) pair. A cooldown is armed only after a probe observed that the
// source could not be contacted or could not answer normally; sources that
// answer (including definitive 404/412 responses) stay unthrottled so a
// healthy quorum keeps refreshing at the read cadence.
type probeGate struct {
	mu    sync.Mutex
	state map[string]map[string]sourcePace
}

func newProbeGate() *probeGate {
	return &probeGate{state: make(map[string]map[string]sourcePace)}
}

// acquire reports whether a probe may be dispatched for (key, source) at now.
// It returns false while a failure cooldown is still running. Acquiring does
// not arm anything; record must be called with the probe outcome afterwards.
func (g *probeGate) acquire(key, source string, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	byKey := g.state[key]
	if byKey == nil {
		return true
	}
	p, ok := byKey[source]
	if ok && p.failed && now.Before(p.nextProbeAt) {
		return false
	}
	return true
}

// record applies the outcome of a dispatched probe, arming or clearing the
// failure cooldown for (key, source).
func (g *probeGate) record(key, source string, now time.Time, probeErr error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	byKey := g.state[key]
	if byKey == nil {
		byKey = make(map[string]sourcePace)
		g.state[key] = byKey
	}
	p := byKey[source]
	if originContactFailure(probeErr) {
		p.failed = true
		p.nextProbeAt = now.Add(probePaceInterval)
		byKey[source] = p
		g.sweepLocked(now)
		return
	}
	// The source answered: it is reachable, so any previous cooldown is over.
	p.failed = false
	p.nextProbeAt = time.Time{}
	byKey[source] = p
}

// resumption returns the instant at which every one of the given sources has
// left its failure cooldown, i.e. the earliest time a new ballot can contact
// the whole origin set again. It is used to bridge the key-level retry
// backoff to the fixed 500ms per-source pace so read-driven recovery is not
// delayed by the two timers re-aligning against each other.
func (g *probeGate) resumption(key string, sources []mirror.Source) time.Time {
	var latest time.Time
	g.mu.Lock()
	defer g.mu.Unlock()
	if byKey := g.state[key]; byKey != nil {
		for _, s := range sources {
			if p, ok := byKey[s.Name]; ok && p.failed && p.nextProbeAt.After(latest) {
				latest = p.nextProbeAt
			}
		}
	}
	return latest
}

// sweepLocked drops bookkeeping for cooldowns that have long expired so the
// map cannot grow without bound across distinct operator-refreshed keys.
func (g *probeGate) sweepLocked(now time.Time) {
	if len(g.state) < paceEntryLimit/3 {
		return
	}
	for key, byKey := range g.state {
		for source, p := range byKey {
			if !p.failed || !now.Before(p.nextProbeAt.Add(probePaceInterval)) {
				delete(byKey, source)
			}
		}
		if len(byKey) == 0 {
			delete(g.state, key)
		}
	}
}

// originContactFailure reports whether a probe error indicates the mirror was
// unreachable or unusable rather than a definitive version answer.
func originContactFailure(err error) bool {
	if err == nil {
		return false
	}
	// 404 (key absent) and 412 (precondition mismatch) prove the HTTP peer
	// answered, so the source is not a lost origin.
	if errors.Is(err, contract.ErrMissing) || errors.Is(err, contract.ErrConflict) {
		return false
	}
	return true
}

// allPaced reports whether every ballot vote is a pace-suppression placeholder
// (i.e. the job contacted no origin at all).
func allPaced(votes []vote) bool {
	if len(votes) == 0 {
		return false
	}
	for _, v := range votes {
		if !errors.Is(v.err, ErrProbePaced) {
			return false
		}
	}
	return true
}
