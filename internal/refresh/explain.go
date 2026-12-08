package refresh

import (
	"time"

	"cachequorum/internal/contract"
)

type Explanation struct {
	At             time.Time         `json:"at"`
	Key            string            `json:"key"`
	Mode           ReadMode          `json:"mode"`
	Revision       uint64            `json:"policy_revision"`
	MatchedPrefix  string            `json:"matched_prefix,omitempty"`
	Cached         *contract.Version `json:"cached,omitempty"`
	Dispute        *Dispute          `json:"dispute,omitempty"`
	BodyPresent    bool              `json:"body_present"`
	AgeMS          *int64            `json:"age_ms,omitempty"`
	FreshWithinMS  int64             `json:"fresh_within_ms"`
	StaleWithinMS  int64             `json:"stale_within_ms"`
	WaitMS         int64             `json:"wait_ms"`
	LocalChoice    string            `json:"local_choice"`
	Reason         string            `json:"reason"`
	RefreshEnabled bool              `json:"refresh_enabled"`
	Admission      string            `json:"admission"`
	Backoff        *Failure          `json:"backoff,omitempty"`
}

func (e *Engine) Explain(key string, q Requirement) Explanation {
	now := time.Now()
	rev, p, prefix := e.policies.Resolve(key)
	freshness := durationLimit(p.Freshness(), q.AgeLimit)
	staleness := durationLimit(p.Staleness(), q.AgeLimit)
	out := Explanation{At: now.UTC(), Key: key, Mode: q.Mode, Revision: rev, MatchedPrefix: prefix,
		FreshWithinMS: freshness.Milliseconds(), StaleWithinMS: staleness.Milliseconds(),
		WaitMS:      durationLimit(p.ReadWait(), q.WaitLimit).Milliseconds(),
		LocalChoice: "none", RefreshEnabled: p.Enabled, Admission: "none", Dispute: e.Dispute(key)}
	current, ok := e.store.Current(key)
	if !ok {
		out.Reason = "no-current"
	} else {
		age := current.Age(now)
		ms := age.Milliseconds()
		out.Cached = &current
		out.AgeMS = &ms
		out.BodyPresent = e.store.Present(current.Artifact)
		switch {
		case current.Generation < q.MinGeneration:
			out.Reason = "generation-too-old"
		case !out.BodyPresent:
			out.Reason = "body-missing"
		case age <= freshness:
			out.LocalChoice = "fresh"
			out.Reason = "within-fresh-age"
		case (q.Mode == Cached || q.Mode == Available && p.StaleOnError) && age <= staleness:
			out.LocalChoice = "stale"
			out.Reason = "within-stale-age"
		default:
			out.Reason = "age-exceeded"
		}
	}
	if out.Dispute != nil && q.MinGeneration >= out.Dispute.Generation &&
		(out.Cached == nil || out.Cached.Generation < out.Dispute.Generation) {
		out.Reason = CodeDispute
		out.LocalChoice = "none"
	}
	if q.Mode == Cached || out.LocalChoice == "fresh" {
		return out
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	block, blocked := e.blocked[key]
	switch {
	case e.stopped || !p.Enabled:
		out.Admission = "paused"
	case e.jobs[key] != nil:
		out.Admission = "join"
	case blocked && now.Before(block.Until) && block.Revision == rev:
		out.Admission = "backoff"
		out.Backoff = &block
	case e.active >= p.Workers && len(e.pending) >= p.Pending:
		out.Admission = "busy"
	default:
		out.Admission = "can-queue"
	}
	return out
}
