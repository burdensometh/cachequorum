package contract

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

func TestErrorUnavailableRetryHint(t *testing.T) {
	rec := httptest.NewRecorder()
	ErrorUnavailable(rec, "freshness-unavailable", ErrUnavailable, 499*time.Millisecond)

	if rec.Code != 503 {
		t.Fatalf("status=%d want 503", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After=%q want 1 (ceil of 499ms in seconds)", got)
	}
	if got := rec.Header().Get("X-Cq-Retry-After-Ms"); got != "499" {
		t.Fatalf("X-Cq-Retry-After-Ms=%q want 499", got)
	}
	var body Failure
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Code != "freshness-unavailable" || body.RetryAfterMS != 499 {
		t.Fatalf("body=%+v", body)
	}

	// A whole-second estimate renders the standard header unchanged.
	rec2 := httptest.NewRecorder()
	ErrorUnavailable(rec2, "freshness-unavailable", ErrUnavailable, 1500*time.Millisecond)
	if got := rec2.Header().Get("Retry-After"); got != "2" {
		t.Fatalf("Retry-After=%q want 2", got)
	}
	if got := rec2.Header().Get("X-Cq-Retry-After-Ms"); got != "1500" {
		t.Fatalf("X-Cq-Retry-After-Ms=%q want 1500", got)
	}
}

func TestErrorUnavailableWithoutHintSetsNoRetryHeaders(t *testing.T) {
	rec := httptest.NewRecorder()
	ErrorUnavailable(rec, "freshness-unavailable", ErrUnavailable, 0)
	if got := rec.Header().Get("Retry-After"); got != "" {
		t.Fatalf("unexpected Retry-After=%q", got)
	}
}
