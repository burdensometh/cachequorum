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
	Commit   bool   `json:"commit"`
	// StateToken and the two removal lists are echoed back from a
	// preview response; the token is the sole authority on whether the
	// cache changed in the meantime, and the lists pin down exactly
	// what the operator approved.
	StateToken string                `json:"state_token,omitempty"`
	Receipts   []disk.ReceiptRemoval `json:"receipts,omitempty"`
	Objects    []disk.ObjectRemoval  `json:"objects,omitempty"`
}

// SweepPreview is the read-only answer returned before anything is
// removed. It enumerates the exact receipts and bodies this run would
// touch, the disk space that frees, and the token required to commit.
type SweepPreview struct {
	PolicyRevision uint64                `json:"policy_revision"`
	Captured       time.Time             `json:"captured"`
	StateToken     string                `json:"state_token"`
	Options        disk.SweepOptions     `json:"options"`
	Report         disk.SweepReport      `json:"report"`
	Receipts       []disk.ReceiptRemoval `json:"receipts"`
	Objects        []disk.ObjectRemoval  `json:"objects"`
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

	// A commit must present the token issued by an earlier preview and
	// must not restate dry_run; the two phases are explicit.
	if input.Commit {
		if input.DryRun || input.StateToken == "" {
			contract.ReplyError(w, contract.ErrInvalid)
			return
		}
		s.commitSweep(w, current.Revision, o, input.StateToken, input.Receipts, input.Objects, "operator")
		return
	}

	now := time.Now()
	plan, err := s.store.PreviewSweep(now, o)
	elapsed := time.Since(now)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	report := disk.SweepReport{
		EligibleReceipts:   plan.EligibleReceipts,
		ReclaimableObjects: plan.ReclaimableObjects,
		ReclaimableBytes:   plan.ReclaimableBytes,
		DeferredReaders:    plan.DeferredReaders,
	}
	s.metrics.Add("disk", "operator", "preview", elapsed, 0)
	s.events.Add(observe.Event{Kind: "sweep", Outcome: "preview", Revision: current.Revision,
		Detail: "operator", DurationMS: elapsed.Milliseconds()})
	contract.JSON(w, http.StatusOK, SweepPreview{
		PolicyRevision: current.Revision,
		Captured:       now.UTC(),
		StateToken:     plan.StateToken,
		Options:        o,
		Report:         report,
		Receipts:       plan.Receipts,
		Objects:        plan.Objects,
	})
}

func (s *Service) commitSweep(w http.ResponseWriter, rev uint64, o disk.SweepOptions, token string,
	receipts []disk.ReceiptRemoval, objects []disk.ObjectRemoval, source string) {
	// Rebuild the approved plan from the echoed preview. CommitSweep
	// recomputes the state fingerprint under the store lock and refuses
	// everything on mismatch, so a new reference or a changed read
	// lease between preview and commit cannot delete a partial set.
	if receipts == nil {
		receipts = []disk.ReceiptRemoval{}
	}
	if objects == nil {
		objects = []disk.ObjectRemoval{}
	}
	if len(receipts) > o.DeleteLimit {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	plan := disk.SweepPlan{
		Options:          o,
		StateToken:       token,
		Receipts:         receipts,
		Objects:          objects,
		RemovedReceipts:  len(receipts),
		RemovedObjects:   len(objects),
		EligibleReceipts: len(receipts),
	}
	for _, obj := range objects {
		plan.RemovedBytes += obj.Bytes
		plan.ReclaimableObjects++
		plan.ReclaimableBytes += obj.Bytes
	}
	now := time.Now()
	report, err := s.store.CommitSweep(plan)
	elapsed := time.Since(now)
	state := TrimState{At: now.UTC(), PolicyRevision: rev, Report: report}
	outcome := "ok"
	if err != nil {
		state.Error = err.Error()
		outcome = "conflict"
	}
	s.muTrim.Lock()
	if !state.At.Before(s.trim.At) {
		s.trim = state
	}
	s.muTrim.Unlock()
	s.metrics.Add("disk", source, outcome, elapsed, report.RemovedBytes)
	s.events.Add(observe.Event{Kind: "sweep", Outcome: outcome, Revision: rev, Bytes: report.RemovedBytes,
		Detail: source, DurationMS: elapsed.Milliseconds()})
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	contract.JSON(w, http.StatusOK, report)
}

// runPeriodicSweep previews and commits atomically inside the store:
// the same lock guards both phases, so a background trim can never
// commit against state it did not preview.
func (s *Service) runPeriodicSweep(rev uint64, o disk.SweepOptions) {
	now := time.Now()
	report, err := s.store.Sweep(now, o)
	elapsed := time.Since(now)
	state := TrimState{At: now.UTC(), PolicyRevision: rev, Report: report}
	outcome := "ok"
	if err != nil {
		state.Error = err.Error()
		outcome = "error"
	}
	s.muTrim.Lock()
	if !state.At.Before(s.trim.At) {
		s.trim = state
	}
	s.muTrim.Unlock()
	s.metrics.Add("disk", "periodic", outcome, elapsed, report.RemovedBytes)
	s.events.Add(observe.Event{Kind: "sweep", Outcome: outcome, Revision: rev, Bytes: report.RemovedBytes,
		Detail: "periodic", DurationMS: elapsed.Milliseconds()})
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
			s.runPeriodicSweep(current.Revision, o)
		}
	}
}
