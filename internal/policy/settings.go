package policy

import (
	"fmt"
	"time"

	"cachequorum/internal/contract"
)

const (
	MaxRules   = 24
	MaxAgeMS   = 86_400_000
	MaxWaitMS  = 30_000
	MaxHistory = 32
)

type Settings struct {
	FreshMS        int  `json:"fresh_ms"`
	StaleMS        int  `json:"stale_ms"`
	ProbeMS        int  `json:"probe_ms"`
	FetchMS        int  `json:"fetch_ms"`
	WaitMS         int  `json:"wait_ms"`
	RetryMS        int  `json:"retry_ms"`
	Quorum         int  `json:"quorum"`
	Workers        int  `json:"workers"`
	Pending        int  `json:"pending"`
	Enabled        bool `json:"enabled"`
	StaleOnError   bool `json:"stale_on_error"`
	Retain         int  `json:"retain"`
	RetireMS       int  `json:"retire_ms"`
	TrimIntervalMS int  `json:"trim_interval_ms"`
}

func Defaults() Settings {
	return Settings{FreshMS: 800, StaleMS: 12000, ProbeMS: 400, FetchMS: 2500, WaitMS: 1100, RetryMS: 100,
		Quorum: 2, Workers: 4, Pending: 24, Enabled: true, StaleOnError: true, Retain: 2, RetireMS: 5000, TrimIntervalMS: 0}
}
func bad(name string) error {
	return fmt.Errorf("%w: invalid policy field %s", contract.ErrInvalid, name)
}
func interval(value, lo, hi int) bool { return value >= lo && value <= hi }
func (s Settings) Check(sources int) error {
	checks := []struct {
		name string
		ok   bool
	}{
		{"fresh_ms", interval(s.FreshMS, 0, MaxAgeMS)},
		{"stale_ms", interval(s.StaleMS, s.FreshMS, MaxAgeMS)},
		{"probe_ms", interval(s.ProbeMS, 10, MaxWaitMS)},
		{"fetch_ms", interval(s.FetchMS, 10, MaxWaitMS)},
		{"wait_ms", interval(s.WaitMS, 0, MaxWaitMS)},
		{"retry_ms", interval(s.RetryMS, 0, MaxWaitMS)},
		{"quorum", interval(s.Quorum, 1, sources)},
		{"workers", interval(s.Workers, 1, 32)},
		{"pending", interval(s.Pending, 0, 128)},
		{"retain", interval(s.Retain, 1, 1000)},
		{"retire_ms", interval(s.RetireMS, 0, MaxAgeMS)},
		{"trim_interval_ms", s.TrimIntervalMS == 0 || interval(s.TrimIntervalMS, 50, MaxAgeMS)},
	}
	for _, check := range checks {
		if !check.ok {
			return bad(check.name)
		}
	}
	return nil
}
func (ms Settings) Freshness() time.Duration  { return time.Duration(ms.FreshMS) * time.Millisecond }
func (ms Settings) Staleness() time.Duration  { return time.Duration(ms.StaleMS) * time.Millisecond }
func (ms Settings) ProbeTime() time.Duration  { return time.Duration(ms.ProbeMS) * time.Millisecond }
func (ms Settings) FetchTime() time.Duration  { return time.Duration(ms.FetchMS) * time.Millisecond }
func (ms Settings) ReadWait() time.Duration   { return time.Duration(ms.WaitMS) * time.Millisecond }
func (ms Settings) RetryDelay() time.Duration { return time.Duration(ms.RetryMS) * time.Millisecond }
func (ms Settings) RetireAge() time.Duration  { return time.Duration(ms.RetireMS) * time.Millisecond }
func (ms Settings) TrimInterval() time.Duration {
	return time.Duration(ms.TrimIntervalMS) * time.Millisecond
}
