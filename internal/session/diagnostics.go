package session

import (
	"context"
	"net/http"
	"time"

	"cachequorum/internal/contract"
)

func (s *Service) compareOrigins(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	after := q.Get("after")
	if after != "" && contract.Key(after) != nil {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	limit, err := contract.QueryInt(r, "limit", 40, 100)
	if err != nil || limit < 1 {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	wait, err := contract.QueryInt(r, "wait_ms", 1500, 5000)
	if err != nil || wait < 10 {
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
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(wait)*time.Millisecond)
	defer cancel()
	contract.JSON(w, 200, s.engine.Reconcile(ctx, after, limit))
}
func (s *Service) explain(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := contract.Key(key); err != nil {
		contract.ReplyError(w, err)
		return
	}
	req, err := readRequirement(r)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	contract.JSON(w, 200, s.engine.Explain(key, req))
}
