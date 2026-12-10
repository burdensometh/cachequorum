package session

import (
	"context"
	"net/http"
	"sort"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/observe"
)

type scrubRequest struct {
	Prefix string `json:"prefix"`
	After  string `json:"after"`
	Limit  int    `json:"limit"`
	Bytes  int64  `json:"bytes"`
	WaitMS int    `json:"wait_ms"`
}

func (s *Service) scrub(w http.ResponseWriter, r *http.Request) {
	input := scrubRequest{Limit: 25, Bytes: 64 << 20, WaitMS: 5000}
	if err := contract.Decode(w, r, 8192, &input); err != nil {
		contract.ReplyError(w, err)
		return
	}
	if input.WaitMS < 1 || input.WaitMS > 15000 {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	select {
	case s.verifySlots <- struct{}{}:
		defer func() { <-s.verifySlots }()
	default:
		contract.ReplyError(w, contract.ErrLimit)
		return
	}
	now := time.Now()
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(input.WaitMS)*time.Millisecond)
	defer cancel()
	report, err := s.store.Scrub(ctx, disk.Scrub{Prefix: input.Prefix, After: input.After, Limit: input.Limit, Budget: input.Bytes})
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	elapsed := time.Since(now)
	outcome := "complete"
	if !report.Complete {
		outcome = "partial"
	}
	s.metrics.Add("disk", "scrub", outcome, elapsed, report.BytesRead)
	s.events.Add(observe.Event{Kind: "scrub", Outcome: outcome, Bytes: report.BytesRead, DurationMS: elapsed.Milliseconds()})
	contract.JSON(w, http.StatusOK, report)
}

func (s *Service) quarantine(w http.ResponseWriter, _ *http.Request) {
	markers := s.store.QuarantinePage()
	sort.Slice(markers, func(i, j int) bool { return markers[i].Digest < markers[j].Digest })
	contract.JSON(w, http.StatusOK, map[string]any{"quarantined": len(markers), "items": markers})
}
