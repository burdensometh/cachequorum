package session

import (
	"context"
	"net/http"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/observe"
	"cachequorum/internal/policy"
	"cachequorum/internal/refresh"
)

func (s *Service) getPolicy(w http.ResponseWriter, _ *http.Request) {
	contract.JSON(w, 200, s.policy.Current())
}
func (s *Service) policyHistory(w http.ResponseWriter, r *http.Request) {
	n, err := pageSize(r)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	after, err := contract.OptionalUint(r.URL.Query().Get("after"), 0, ^uint64(0))
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	contract.JSON(w, 200, s.policy.History(after, n))
}
func (s *Service) patchPolicy(w http.ResponseWriter, r *http.Request) {
	var input policy.Change
	if err := contract.Decode(w, r, 24<<10, &input); err != nil {
		contract.ReplyError(w, err)
		return
	}
	snap, err := s.policy.Apply(input, time.Now())
	s.replyPolicy(w, snap, err, "apply")
}
func (s *Service) rollbackPolicy(w http.ResponseWriter, r *http.Request) {
	var input policy.Undo
	if err := contract.Decode(w, r, 8192, &input); err != nil {
		contract.ReplyError(w, err)
		return
	}
	snap, err := s.policy.Rollback(input, time.Now())
	s.replyPolicy(w, snap, err, "rollback")
}
func (s *Service) replyPolicy(w http.ResponseWriter, snap policy.Snapshot, err error, action string) {
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	s.engine.Pulse()
	s.events.Add(observe.Event{Kind: "policy", Outcome: action, Revision: snap.Revision, Detail: snap.Note})
	contract.JSON(w, 200, snap)
}

type refreshReply struct {
	Key       string           `json:"key"`
	Admission string           `json:"admission"`
	Result    *refresh.Result  `json:"result,omitempty"`
	Failure   *refresh.Failure `json:"failure,omitempty"`
}

func (s *Service) refreshOne(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := contract.Key(key); err != nil {
		contract.ReplyError(w, err)
		return
	}
	wait, err := contract.QueryInt(r, "wait_ms", 0, policy.MaxWaitMS)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	force := r.URL.Query().Get("force")
	if force != "" && force != "true" && force != "false" {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	item := s.engine.Request(key, "manual", force == "true")
	out := refreshReply{Key: key, Admission: item.State}
	if item.Job == nil {
		if item.State == "backoff" {
			out.Failure = &item.Failure
			contract.JSON(w, http.StatusServiceUnavailable, out)
			return
		}
		contract.ReplyError(w, item.Err)
		return
	}
	if wait > 0 {
		ctx, cancel := context.WithTimeout(r.Context(), time.Duration(wait)*time.Millisecond)
		defer cancel()
		if result, err := item.Job.Wait(ctx); err == nil {
			out.Result = &result
			contract.JSON(w, 200, out)
			return
		}
	}
	contract.JSON(w, http.StatusAccepted, out)
}

type warmInput struct {
	Keys []string `json:"keys"`
}

func (s *Service) warm(w http.ResponseWriter, r *http.Request) {
	var input warmInput
	if err := contract.Decode(w, r, 12<<10, &input); err != nil {
		contract.ReplyError(w, err)
		return
	}
	if len(input.Keys) == 0 || len(input.Keys) > 64 {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	seen := make(map[string]bool, len(input.Keys))
	for _, key := range input.Keys {
		if err := contract.Key(key); err != nil {
			contract.ReplyError(w, err)
			return
		}
		if seen[key] {
			contract.ReplyError(w, contract.ErrInvalid)
			return
		}
		seen[key] = true
	}
	items := make([]refreshReply, 0, len(input.Keys))
	for _, key := range input.Keys {
		a := s.engine.Request(key, "warm", false)
		r := refreshReply{Key: key, Admission: a.State}
		if a.State == "backoff" {
			r.Failure = &a.Failure
		}
		items = append(items, r)
	}
	contract.JSON(w, http.StatusAccepted, items)
}
