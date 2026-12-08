package refresh

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"cachequorum/internal/contract"
)

// CodeDispute is the result/read outcome for a generation whose mirrors
// reported different bytes for the same key and generation. A disputed
// generation is quarantined: it is never installed or served, and reads that
// target it receive an explicit conflict. Recovery requires a later,
// consistently voted and body-verified higher generation.
const CodeDispute = contract.DisputeCode

// StatusOldGeneration marks a served body that belongs to an earlier verified
// generation while a newer generation of the same key is under dispute.
const StatusOldGeneration = "old-generation"

// DisputeVariant is one exact byte variant observed for a disputed generation.
type DisputeVariant struct {
	Digest  string   `json:"sha256"`
	Size    int64    `json:"size"`
	Sources []string `json:"sources"`
}

// DisputedGeneration records the divergent variants seen for one generation.
type DisputedGeneration struct {
	Generation uint64           `json:"generation"`
	Variants   []DisputeVariant `json:"variants"`
	FirstSeen  time.Time        `json:"first_seen"`
	LastSeen   time.Time        `json:"last_seen"`
}

// Dispute is the active quarantine record for one key. Only one record per
// key is kept; it accumulates every generation known to have diverged.
type Dispute struct {
	Key         string               `json:"key"`
	Generation  uint64               `json:"generation"`
	Generations []DisputedGeneration `json:"generations"`
	DetectedAt  time.Time            `json:"detected_at"`
	UpdatedAt   time.Time            `json:"updated_at"`
	Revision    uint64               `json:"policy_revision"`
}

func (d *Dispute) clone() *Dispute {
	if d == nil {
		return nil
	}
	out := *d
	out.Generations = make([]DisputedGeneration, len(d.Generations))
	for i, g := range d.Generations {
		out.Generations[i] = g
		out.Generations[i].Variants = append([]DisputeVariant(nil), g.Variants...)
		for j := range out.Generations[i].Variants {
			out.Generations[i].Variants[j].Sources = append([]string(nil), g.Variants[j].Sources...)
		}
	}
	return &out
}

// DisputeError builds the conflict error carried by selections and results.
func DisputeError(d *Dispute) error {
	if d == nil {
		return fmt.Errorf("%w", contract.ErrDisputed)
	}
	return fmt.Errorf("%w: key %s generation %d has incompatible bytes across mirrors (%s)",
		contract.ErrDisputed, d.Key, d.Generation, d.describeVariants())
}

func (d *Dispute) describeVariants() string {
	parts := make([]string, 0, len(d.Generations))
	for _, g := range d.Generations {
		variants := make([]string, 0, len(g.Variants))
		for _, v := range g.Variants {
			variants = append(variants, fmt.Sprintf("%s(%d bytes,%s)", v.Digest[:min(12, len(v.Digest))], v.Size, strings.Join(v.Sources, "+")))
		}
		sort.Strings(variants)
		parts = append(parts, fmt.Sprintf("gen %d: %s", g.Generation, strings.Join(variants, " vs ")))
	}
	return strings.Join(parts, "; ")
}

// DetectDispute inspects ballot votes and returns a dispute record whenever at
// least one generation has two or more distinct (size, SHA-256) byte groups
// among successful mirror responses. Votes that failed are ignored: a mirror
// outage is a quorum problem, not a byte contradiction.
func DetectDispute(key string, votes []vote, revision uint64, now time.Time) *Dispute {
	byGeneration := make(map[uint64]map[fingerprint][]string)
	for _, v := range votes {
		if v.err != nil {
			continue
		}
		id := fingerprint{generation: v.a.Generation, size: v.a.Size, digest: v.a.Digest}
		groups := byGeneration[id.generation]
		if groups == nil {
			groups = make(map[fingerprint][]string)
			byGeneration[id.generation] = groups
		}
		groups[id] = append(groups[id], v.source.Name)
	}
	generations := make([]DisputedGeneration, 0)
	for generation, groups := range byGeneration {
		if len(groups) < 2 {
			continue
		}
		item := DisputedGeneration{Generation: generation, FirstSeen: now, LastSeen: now}
		for id, sources := range groups {
			sort.Strings(sources)
			item.Variants = append(item.Variants, DisputeVariant{Digest: id.digest, Size: id.size, Sources: append([]string(nil), sources...)})
		}
		sort.Slice(item.Variants, func(i, j int) bool {
			a, b := item.Variants[i], item.Variants[j]
			if len(a.Sources) != len(b.Sources) {
				return len(a.Sources) > len(b.Sources)
			}
			return a.Digest < b.Digest
		})
		generations = append(generations, item)
	}
	if len(generations) == 0 {
		return nil
	}
	sort.Slice(generations, func(i, j int) bool { return generations[i].Generation > generations[j].Generation })
	return &Dispute{Key: key, Generation: generations[0].Generation, Generations: generations,
		DetectedAt: now, UpdatedAt: now, Revision: revision}
}

// rememberDispute merges a fresh observation into the key's quarantine record.
// Existing generations stay quarantined even if a later ballot happens to
// agree on them; release only happens through a higher verified generation.
func (e *Engine) rememberDispute(fresh *Dispute) *Dispute {
	if fresh == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	d := e.disputes[fresh.Key]
	if d == nil {
		d = fresh.clone()
		e.disputes[fresh.Key] = d
		return d.clone()
	}
	d.UpdatedAt = fresh.UpdatedAt
	if fresh.Revision != 0 {
		d.Revision = fresh.Revision
	}
	for _, incoming := range fresh.Generations {
		idx := -1
		for i := range d.Generations {
			if d.Generations[i].Generation == incoming.Generation {
				idx = i
				break
			}
		}
		if idx < 0 {
			d.Generations = append(d.Generations, incoming)
			continue
		}
		current := &d.Generations[idx]
		current.LastSeen = incoming.LastSeen
		for _, iv := range incoming.Variants {
			vi := -1
			for j := range current.Variants {
				if current.Variants[j].Digest == iv.Digest && current.Variants[j].Size == iv.Size {
					vi = j
					break
				}
			}
			if vi < 0 {
				current.Variants = append(current.Variants, iv)
				continue
			}
			existing := current.Variants[vi].Sources
			for _, src := range iv.Sources {
				if !contains(existing, src) {
					existing = append(existing, src)
				}
			}
			sort.Strings(existing)
			current.Variants[vi].Sources = existing
		}
	}
	sort.Slice(d.Generations, func(i, j int) bool { return d.Generations[i].Generation > d.Generations[j].Generation })
	d.Generation = d.Generations[0].Generation
	return d.clone()
}

func contains(values []string, want string) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}

// Dispute returns a clone of the active dispute for key, or nil.
func (e *Engine) Dispute(key string) *Dispute {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.disputes[key].clone()
}

// Disputes returns all active quarantine records sorted by key.
func (e *Engine) Disputes() []Dispute {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Dispute, 0, len(e.disputes))
	for _, d := range e.disputes {
		out = append(out, *d.clone())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// disputeForGeneration returns the active record when generation itself is
// quarantined for key.
func (e *Engine) disputeForGeneration(key string, generation uint64) *Dispute {
	e.mu.Lock()
	defer e.mu.Unlock()
	d := e.disputes[key]
	if d == nil {
		return nil
	}
	for i := range d.Generations {
		if d.Generations[i].Generation == generation {
			return d.clone()
		}
	}
	return nil
}

// oldGenerationDispute returns the active dispute when its newest quarantined
// generation is strictly newer than the served generation.
func (e *Engine) oldGenerationDispute(key string, servedGeneration uint64) *Dispute {
	d := e.Dispute(key)
	if d != nil && d.Generation > servedGeneration {
		return d
	}
	return nil
}

// ConditionalDispute returns the active dispute when any conditional entity
// tag (If-Match, If-None-Match or a strong If-Range validator) names a
// quarantined generation for key.
func (e *Engine) ConditionalDispute(key string, headers ...string) *Dispute {
	for _, generation := range contract.ConditionalGenerations(headers...) {
		if d := e.disputeForGeneration(key, generation); d != nil {
			return d
		}
	}
	return nil
}

// resolveDispute releases the quarantine for key once a generation strictly
// higher than every quarantined generation has been verified and installed.
func (e *Engine) resolveDispute(key string, installedGeneration uint64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	d := e.disputes[key]
	if d == nil || installedGeneration <= d.Generation {
		return false
	}
	delete(e.disputes, key)
	return true
}
