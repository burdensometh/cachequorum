package session

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/observe"
)

func (s *Service) health(w http.ResponseWriter, _ *http.Request) {
	contract.JSON(w, 200, map[string]any{"ok": true, "pid": os.Getpid(), "started": s.started.UTC()})
}
func (s *Service) status(w http.ResponseWriter, _ *http.Request) {
	usage, err := s.store.Usage()
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	s.muTrim.Lock()
	trim := s.trim
	s.muTrim.Unlock()
	contract.JSON(w, 200, map[string]any{
		"pid": os.Getpid(), "uptime_ms": time.Since(s.started).Milliseconds(), "started": s.started.UTC(),
		"policy_revision": s.policy.Current().Revision, "refresh": s.engine.Status(),
		"connections": s.connections.Snapshot(), "usage": usage, "trim": trim,
	})
}
func (s *Service) usage(w http.ResponseWriter, _ *http.Request) {
	usage, err := s.store.Usage()
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	contract.JSON(w, 200, usage)
}
func (s *Service) io(w http.ResponseWriter, _ *http.Request) {
	contract.JSON(w, 200, observe.Sample())
}
func (s *Service) metricPage(w http.ResponseWriter, r *http.Request) {
	contract.JSON(w, 200, s.metrics.Snapshot(r.URL.Query().Get("group")))
}
func (s *Service) backoffs(w http.ResponseWriter, _ *http.Request) {
	contract.JSON(w, 200, s.engine.Backoffs())
}
func pageSize(r *http.Request) (int, error) {
	n, err := contract.QueryInt(r, "limit", contract.DefaultPage, contract.MaxPage)
	if err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, fmt.Errorf("%w: limit must be positive", contract.ErrInvalid)
	}
	return n, nil
}
func (s *Service) eventPage(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	cursor, err := contract.OptionalUint(q.Get("after"), 0, ^uint64(0))
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	limit, err := pageSize(r)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	wait, err := contract.QueryInt(r, "wait_ms", 0, 5000)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	filter := observe.Filter{Kind: q.Get("kind"), Key: q.Get("key"), Source: q.Get("source")}
	if wait == 0 {
		contract.JSON(w, 200, s.events.Page(cursor, filter, limit))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(wait)*time.Millisecond)
	defer cancel()
	contract.JSON(w, 200, s.events.Wait(ctx, cursor, filter, limit))
}
func (s *Service) catalog(w http.ResponseWriter, r *http.Request) {
	n, err := pageSize(r)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	q := r.URL.Query()
	after, prefix := q.Get("after"), q.Get("prefix")
	for _, k := range []string{after, prefix} {
		if k != "" && contract.Key(k) != nil {
			contract.ReplyError(w, contract.ErrInvalid)
			return
		}
	}
	contract.JSON(w, 200, s.store.Page(after, prefix, n))
}
func (s *Service) keyHistory(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := contract.Key(key); err != nil {
		contract.ReplyError(w, err)
		return
	}
	before, err := contract.OptionalUint(r.URL.Query().Get("before"), 0, ^uint64(0))
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	n, err := pageSize(r)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	versions := s.store.History(key, before, n)
	contract.JSON(w, 200, map[string]any{"key": key, "versions": versions})
}
func (s *Service) inspect(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := contract.Key(key); err != nil {
		contract.ReplyError(w, err)
		return
	}
	g, err := contract.OptionalUint(r.URL.Query().Get("generation"), 0, ^uint64(0))
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	select {
	case s.verifySlots <- struct{}{}:
		defer func() { <-s.verifySlots }()
	default:
		contract.ReplyError(w, contract.ErrLimit)
		return
	}
	result, err := s.store.Inspect(r.Context(), key, g)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	contract.JSON(w, 200, result)
}
