package refresh

import (
	"fmt"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/policy"
)

type Cohort struct {
	Prefix      string `json:"prefix"`
	After       string `json:"after"`
	Limit       int    `json:"limit"`
	Budget      int    `json:"budget"`
	LookaheadMS int    `json:"lookahead_ms"`
	IfRevision  uint64 `json:"if_revision"`
	DryRun      bool   `json:"dry_run"`
}
type CohortEntry struct {
	Key        string `json:"key"`
	Revision   uint64 `json:"version_policy_revision"`
	Generation uint64 `json:"generation"`
	AgeMS      int64  `json:"age_ms"`
	FreshMS    int    `json:"fresh_ms"`
	Result     string `json:"result"`
}
type CohortReport struct {
	PolicyRevision uint64        `json:"policy_revision"`
	Captured       time.Time     `json:"captured"`
	Items          []CohortEntry `json:"items"`
	Next           string        `json:"next,omitempty"`
	Budget         int           `json:"budget"`
	Submitted      int           `json:"submitted"`
	Changed        bool          `json:"policy_changed"`
	Preview        bool          `json:"dry_run"`
}

func (c Cohort) Check() error {
	for _, key := range []string{c.Prefix, c.After} {
		if key != "" && contract.Key(key) != nil {
			return contract.ErrInvalid
		}
	}
	if c.Limit < 1 || c.Limit > 100 || c.Budget < 1 || c.Budget > c.Limit {
		return fmt.Errorf("%w: expected 1 ≤ budget ≤ limit ≤ 100", contract.ErrInvalid)
	}
	if c.LookaheadMS < 0 || c.LookaheadMS > policy.MaxWaitMS {
		return contract.ErrInvalid
	}
	if !c.DryRun && c.IfRevision == 0 {
		return fmt.Errorf("%w: execution requires a policy revision", contract.ErrInvalid)
	}
	return nil
}
func cohortCheck(now time.Time, entry disk.Entry, c Cohort, settings policy.Settings) CohortEntry {
	age := entry.Current.Age(now)
	result := ""
	switch {
	case !settings.Enabled:
		result = "paused"
	case !entry.BodyPresent:
		result = "restore-body"
	case age > settings.Freshness():
		result = "expired"
	case age+time.Duration(c.LookaheadMS)*time.Millisecond >= settings.Freshness():
		result = "approaching"
	default:
		result = "unchanged"
	}
	return CohortEntry{Key: entry.Key, Revision: entry.Current.PolicyRevision,
		Generation: entry.Current.Generation, AgeMS: age.Milliseconds(), FreshMS: settings.FreshMS, Result: result}
}
func shouldQueue(result string) bool {
	return result == "restore-body" || result == "expired" || result == "approaching"
}
func (e *Engine) Cohort(input Cohort) (CohortReport, error) {
	if err := input.Check(); err != nil {
		return CohortReport{}, err
	}
	p := e.policies.Current()
	if input.IfRevision != 0 && p.Revision != input.IfRevision {
		return CohortReport{}, fmt.Errorf("%w: current policy revision %d", contract.ErrConflict, p.Revision)
	}
	now := time.Now()
	page := e.store.Page(input.After, input.Prefix, input.Limit)
	report := CohortReport{Captured: now.UTC(), PolicyRevision: p.Revision, Next: page.Next,
		Items: make([]CohortEntry, 0, len(page.Items)), Budget: input.Budget, Preview: input.DryRun}
	for _, entry := range page.Items {
		settings, _ := p.Match(entry.Key)
		item := cohortCheck(now, entry, input, settings)
		if !input.DryRun && shouldQueue(item.Result) {
			item.Result = e.queueCohort(entry.Key, p.Revision, &report)
		}
		report.Items = append(report.Items, item)
	}
	return report, nil
}
func (e *Engine) queueCohort(key string, revision uint64, report *CohortReport) string {
	if report.Changed {
		return "policy-changed"
	}
	if report.Submitted == report.Budget {
		return "budget"
	}
	admission := e.requestAt(key, "cohort", false, revision)
	switch admission.State {
	case "policy-changed":
		report.Changed = true
	case "accepted":
		report.Submitted++
	}
	return admission.State
}
