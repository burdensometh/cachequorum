package session

import (
	"context"
	"net/http"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/observe"
	"cachequorum/internal/policy"
)

type TrimState struct {
	At             time.Time        `json:"at"`
	PolicyRevision uint64           `json:"policy_revision"`
	Report         disk.SweepReport `json:"report"`
	Error          string           `json:"error,omitempty"`
}
type sweepRequest struct {
	Prefix   string `json:"prefix"`
	Keep     *int   `json:"keep,omitempty"`
	MinAgeMS *int   `json:"min_age_ms,omitempty"`
	Limit    *int   `json:"limit,omitempty"`
	DryRun   bool   `json:"dry_run"`
}

func (i sweepRequest) options(s policy.Settings) (disk.SweepOptions, error) {
	o := disk.SweepOptions{Prefix: i.Prefix, Keep: s.Retain, MinAge: s.RetireAge(), DeleteLimit: 128, DryRun: i.DryRun}
	if i.Prefix != "" && contract.Key(i.Prefix) != nil {
		return o, contract.ErrInvalid
	}
	if i.Keep != nil {
		o.Keep = *i.Keep
	}
	if i.MinAgeMS != nil {
		if *i.MinAgeMS < 0 || *i.MinAgeMS > policy.MaxAgeMS {
			return o, contract.ErrInvalid
		}
		o.MinAge = time.Duration(*i.MinAgeMS) * time.Millisecond
	}
	if i.Limit != nil {
		o.DeleteLimit = *i.Limit
	}
	if o.Keep < 1 || o.Keep > 1000 || o.DeleteLimit < 1 || o.DeleteLimit > 1024 {
		return o, contract.ErrInvalid
	}
	return o, nil
}
func (s *Service) sweep(w http.ResponseWriter, r *http.Request) {
	var input sweepRequest
	if err := contract.Decode(w, r, 8192, &input); err != nil {
		contract.ReplyError(w, err)
		return
	}
	current := s.policy.Current()
	o, err := input.options(current.Settings)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	report, err := s.executeSweep(current.Revision, o, "operator")
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	contract.JSON(w, 200, report)
}
func (s *Service) executeSweep(rev uint64, o disk.SweepOptions, source string) (disk.SweepReport, error) {
	now := time.Now()
	report, err := s.store.Sweep(now, o)
	elapsed := time.Since(now)
	state := TrimState{At: now.UTC(), PolicyRevision: rev, Report: report}
	outcome := "ok"
	if o.DryRun {
		outcome = "preview"
	}
	if err != nil {
		state.Error = err.Error()
		outcome = "error"
	}
	if !o.DryRun {
		s.muTrim.Lock()
		if !state.At.Before(s.trim.At) {
			s.trim = state
		}
		s.muTrim.Unlock()
	}
	s.metrics.Add("disk", source, outcome, elapsed, report.RemovedBytes)
	s.events.Add(observe.Event{Kind: "sweep", Outcome: outcome, Revision: rev, Bytes: report.RemovedBytes,
		Detail: source, DurationMS: elapsed.Milliseconds()})
	return report, err
}
func (s *Service) trimLoop(ctx context.Context) {
	defer s.background.Done()
	for ctx.Err() == nil {
		current, changed := s.policy.Watch()
		interval := current.Settings.TrimInterval()
		if interval == 0 {
			select {
			case <-ctx.Done():
				return
			case <-changed:
				continue
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-changed:
			timer.Stop()
		case <-timer.C:
			if s.policy.Current().Revision != current.Revision {
				continue
			}
			o, _ := (sweepRequest{}).options(current.Settings)
			_, _ = s.executeSweep(current.Revision, o, "periodic")
		}
	}
}
