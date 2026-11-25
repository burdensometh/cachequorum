package session

import (
	"context"
	"net/http"
	"time"

	"cachequorum/internal/contract"
)

func (s *Service) mirrorHealth(w http.ResponseWriter, r *http.Request) {
	wait, err := contract.QueryInt(r, "wait_ms", 1000, 5000)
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
	contract.JSON(w, http.StatusOK, s.engine.Dependencies(ctx))
}
