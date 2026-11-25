package policy

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"cachequorum/internal/contract"
)

type Rule struct {
	Prefix       string `json:"prefix"`
	FreshMS      *int   `json:"fresh_ms,omitempty"`
	StaleMS      *int   `json:"stale_ms,omitempty"`
	WaitMS       *int   `json:"wait_ms,omitempty"`
	RetryMS      *int   `json:"retry_ms,omitempty"`
	Quorum       *int   `json:"quorum,omitempty"`
	StaleOnError *bool  `json:"stale_on_error,omitempty"`
}

func assign[T any](dest *T, source *T) {
	if source != nil {
		*dest = *source
	}
}
func (r Rule) Apply(s Settings) Settings {
	assign(&s.FreshMS, r.FreshMS)
	assign(&s.StaleMS, r.StaleMS)
	assign(&s.WaitMS, r.WaitMS)
	assign(&s.RetryMS, r.RetryMS)
	assign(&s.Quorum, r.Quorum)
	assign(&s.StaleOnError, r.StaleOnError)
	return s
}
func cloneValue[T any](value *T) *T {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}
func (r Rule) clone() Rule {
	r.FreshMS = cloneValue(r.FreshMS)
	r.StaleMS = cloneValue(r.StaleMS)
	r.WaitMS = cloneValue(r.WaitMS)
	r.RetryMS = cloneValue(r.RetryMS)
	r.Quorum = cloneValue(r.Quorum)
	r.StaleOnError = cloneValue(r.StaleOnError)
	return r
}

type Snapshot struct {
	Revision uint64    `json:"revision"`
	Applied  time.Time `json:"applied"`
	Note     string    `json:"note,omitempty"`
	Settings Settings  `json:"settings"`
	Rules    []Rule    `json:"rules"`
}

func (s Snapshot) clone() Snapshot {
	rules := make([]Rule, len(s.Rules))
	for i, r := range s.Rules {
		rules[i] = r.clone()
	}
	s.Rules = rules
	return s
}
func (s *Snapshot) order() {
	sort.Slice(s.Rules, func(i, j int) bool {
		a, b := s.Rules[i].Prefix, s.Rules[j].Prefix
		if len(a) != len(b) {
			return len(a) > len(b)
		}
		return a < b
	})
}
func (s Snapshot) Match(key string) (Settings, string) {
	for _, r := range s.Rules {
		if strings.HasPrefix(key, r.Prefix) {
			return r.Apply(s.Settings), r.Prefix
		}
	}
	return s.Settings, ""
}
func (s Snapshot) check(sources int) error {
	if s.Revision == 0 || s.Applied.IsZero() || len(s.Note) > 160 || strings.ContainsAny(s.Note, "\r\n") {
		return bad("revision receipt")
	}
	if err := s.Settings.Check(sources); err != nil {
		return err
	}
	if len(s.Rules) > MaxRules {
		return bad("rules")
	}
	seen := make(map[string]bool, len(s.Rules))
	for _, r := range s.Rules {
		if err := contract.Key(r.Prefix); err != nil {
			return err
		}
		if seen[r.Prefix] {
			return bad("duplicate prefix")
		}
		seen[r.Prefix] = true
		if err := r.Apply(s.Settings).Check(sources); err != nil {
			return fmt.Errorf("prefix %s: %w", r.Prefix, err)
		}
	}
	return nil
}
