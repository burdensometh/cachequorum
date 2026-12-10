package session

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/observe"
	"cachequorum/internal/policy"
	"cachequorum/internal/refresh"
)

func optionalMS(r *http.Request, k string, max int) (*time.Duration, error) {
	raw := r.URL.Query().Get(k)
	if raw == "" {
		return nil, nil
	}
	n, err := contract.OptionalUint(raw, 0, uint64(max))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", k, err)
	}
	d := time.Duration(n) * time.Millisecond
	return &d, nil
}
func readRequirement(r *http.Request) (refresh.Requirement, error) {
	q := refresh.Requirement{Mode: refresh.ReadMode(r.URL.Query().Get("mode"))}
	if q.Mode == "" {
		q.Mode = refresh.Available
	}
	switch q.Mode {
	case refresh.Cached, refresh.Fresh, refresh.Available:
	default:
		return q, fmt.Errorf("%w: unknown read mode", contract.ErrInvalid)
	}
	var err error
	q.MinGeneration, err = contract.OptionalUint(r.URL.Query().Get("min_generation"), 0, ^uint64(0))
	if err != nil {
		return q, err
	}
	q.AgeLimit, err = optionalMS(r, "max_age_ms", policy.MaxAgeMS)
	if err != nil {
		return q, err
	}
	q.WaitLimit, err = optionalMS(r, "wait_ms", policy.MaxWaitMS)
	return q, err
}
func (s *Service) artifact(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := contract.Key(key); err != nil {
		contract.ReplyError(w, err)
		return
	}
	q, err := readRequirement(r)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	select {
	case s.streamSlots <- struct{}{}:
		defer func() { <-s.streamSlots }()
	default:
		contract.ReplyError(w, contract.ErrLimit)
		s.metrics.Add("read", r.Method, "stream-limit", 0, 0)
		return
	}
	start := time.Now()
	selected := s.engine.Select(r.Context(), key, q)
	head := w.Header()
	head.Set("X-Cq-Refresh", selected.Refresh)
	head.Set("X-Cq-Policy", strconv.FormatUint(selected.Revision, 10))
	if selected.Prefix != "" {
		head.Set("X-Cq-Rule", selected.Prefix)
	}
	if !selected.Valid() {
		outcome := sendNoArtifact(w, q, selected)
		s.recordRead(r, key, selected.Revision, 0, outcome, 0, start)
		return
	}
	defer selected.Lease.Close()
	v := selected.Lease.Version
	contract.WriteArtifact(head, v.Artifact)
	head.Set("X-Cq-Verified", v.Verified.Format(time.RFC3339Nano))
	head.Set("X-Cq-Verified-Policy", strconv.FormatUint(v.PolicyRevision, 10))
	head.Set("X-Cq-Sources", v.SourceList())
	head.Set("X-Cq-Freshness", selected.Status)
	head.Set("X-Cq-Age-Ms", strconv.FormatInt(selected.Age.Milliseconds(), 10))
	head.Set("Cache-Control", "private, no-store")
	bytes, outcome := s.replyArtifact(w, r, selected)
	s.recordRead(r, key, selected.Revision, v.Generation, outcome, bytes, start)
}
func sendNoArtifact(w http.ResponseWriter, q refresh.Requirement, sel refresh.Selection) string {
	if q.Mode == refresh.Cached && errors.Is(sel.Err, contract.ErrMissing) {
		contract.Error(w, http.StatusNotFound, "not-cached", contract.ErrMissing)
		return "not-cached"
	}
	if errors.Is(sel.Err, contract.ErrMissing) && sel.Refresh == refresh.CodeAbsent {
		contract.Error(w, http.StatusNotFound, refresh.CodeAbsent, contract.ErrMissing)
		return refresh.CodeAbsent
	}
	// A locally confirmed corrupt body could not be restored. Mirrors were
	// contacted, so this is a bad-gateway integrity failure, never a 200/304.
	if sel.LocalCorrupt && errors.Is(sel.Err, contract.ErrCorrupt) {
		contract.Error(w, http.StatusBadGateway, "corrupt", sel.Err)
		return "corrupt"
	}
	if sel.Refresh == refresh.CodeFetch && errors.Is(sel.Err, contract.ErrCorrupt) {
		contract.Error(w, http.StatusBadGateway, refresh.CodeFetch, sel.Err)
		return "bad-origin"
	}
	if errors.Is(sel.Err, contract.ErrLimit) {
		contract.Error(w, http.StatusTooManyRequests, "busy", sel.Err)
		return "busy"
	}
	if sel.Err == nil {
		sel.Err = contract.ErrUnavailable
	}
	contract.Error(w, http.StatusServiceUnavailable, "freshness-unavailable", sel.Err)
	return "unavailable"
}
func (s *Service) replyArtifact(w http.ResponseWriter, r *http.Request, sel refresh.Selection) (int64, string) {
	meta := sel.Lease.Version.Artifact
	head := w.Header()
	head.Set("Accept-Ranges", "bytes")
	if match := r.Header.Get("If-Match"); match != "" && !contract.StrongMatch(match, meta.ETag()) {
		contract.Error(w, http.StatusPreconditionFailed, "generation-changed", contract.ErrConflict)
		return 0, "previous-generation"
	}
	if contract.MatchETag(r.Header.Get("If-None-Match"), meta.ETag()) {
		w.WriteHeader(http.StatusNotModified)
		return 0, sel.Status + "-unchanged"
	}
	status, start, length := http.StatusOK, int64(0), meta.Size
	if raw := r.Header.Get("Range"); raw != "" {
		match := r.Header.Get("If-Range")
		if match == "" || match == meta.ETag() {
			sub, err := contract.ParseRange(raw, meta.Size)
			if err != nil {
				head.Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
				contract.Error(w, http.StatusRequestedRangeNotSatisfiable, "range", err)
				return 0, "range-error"
			}
			status, start, length = http.StatusPartialContent, sub.Start, sub.Length()
			head.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", sub.Start, sub.End, meta.Size))
		}
	}
	head.Set("Content-Type", "application/octet-stream")
	head.Set("Content-Length", strconv.FormatInt(length, 10))
	if r.Method == http.MethodHead {
		w.WriteHeader(status)
		return 0, sel.Status
	}
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Now().Add(30 * time.Second))
	defer rc.SetWriteDeadline(time.Time{})
	// Borrow already recomputed the full digest before handing over the lease
	// and quarantined any object that failed, so a body reaching here is verified.
	// Full-body deliveries still re-hash as they stream as defence in depth: a
	// decay that occurs after borrow aborts the transfer and re-isolates the
	// object rather than silently completing a 200 with wrong bytes.
	w.WriteHeader(status)
	var n int64
	var err error
	if status == http.StatusOK && start == 0 && length == meta.Size {
		n, err = sel.Lease.CopyVerifiedTo(w)
	} else {
		n, err = io.Copy(w, sel.Lease.Reader(start, length))
	}
	if err != nil {
		return n, "corrupt"
	}
	if n != length {
		return n, "write-error"
	}
	return n, sel.Status
}

func (s *Service) recordRead(r *http.Request, key string, rev, generation uint64, outcome string, n int64, start time.Time) {
	elapsed := time.Since(start)
	s.metrics.Add("read", r.Method, outcome, elapsed, n)
	connection := s.connections.ID(r.Context())
	s.events.Add(observe.Event{Kind: "read", Key: key, Outcome: outcome, Revision: rev,
		Generation: generation, Connection: connection, DurationMS: elapsed.Milliseconds(), Bytes: n})
}
