package session

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/mirror"
)

func testService(t *testing.T) *Service {
	t.Helper()
	root := t.TempDir()
	sources := []mirror.Source{
		{Name: "ash", Address: "http://127.0.0.1:9001"},
		{Name: "birch", Address: "http://127.0.0.1:9002"},
		{Name: "cedar", Address: "http://127.0.0.1:9003"},
	}
	s, err := Open(Config{Root: root, Sources: sources, DiskBytes: contract.MaxObject, MaxKeys: 32,
		EventCount: 128, StreamLimit: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func (s *Service) postSweep(t *testing.T, payload map[string]any) (int, map[string]any) {
	t.Helper()
	body, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, "/ops/sweep", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	s.HTTP().Handler.ServeHTTP(rec, req)
	out := map[string]any{}
	if rec.Body.Len() > 0 {
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("invalid json %q: %v", rec.Body.String(), err)
		}
	}
	return rec.Code, out
}

func installVersion(t *testing.T, s *Service, key string, gen uint64, body []byte) contract.Version {
	t.Helper()
	start := time.Now().UTC()
	v := contract.Version{Artifact: contract.Artifact{Key: key, Generation: gen, Digest: contract.Hash(body),
		Size: int64(len(body)), Published: start}, Verified: start, Sources: []string{"ash", "birch"}, PolicyRevision: 1}
	staged, n, err := s.store.Stage(v.Artifact, bytes.NewReader(body))
	if err != nil || n != v.Size {
		t.Fatalf("stage %d %v", n, err)
	}
	defer staged.Close()
	if err := s.store.Install(v, staged); err != nil {
		t.Fatal(err)
	}
	return v
}

func objectCount(t *testing.T, s *Service) int {
	t.Helper()
	usage, err := s.store.Usage()
	if err != nil {
		t.Fatal(err)
	}
	return usage.Objects
}

// Preview enumerates receipts and bodies but leaves the disk untouched;
// committing the returned token then removes exactly that set.
func TestSweepPreviewThenCommitOverHTTP(t *testing.T) {
	s := testService(t)
	installVersion(t, s, "main", 1, []byte("old-body"))
	installVersion(t, s, "main", 2, []byte("new-body"))
	if objectCount(t, s) != 2 {
		t.Fatal("setup should store two bodies")
	}

	status, preview := s.postSweep(t, map[string]any{"keep": 1, "min_age_ms": 0})
	if status != http.StatusOK {
		t.Fatalf("preview status %d: %v", status, preview)
	}
	token, _ := preview["state_token"].(string)
	if token == "" {
		t.Fatal("preview must issue a state token")
	}
	receipts, _ := preview["receipts"].([]any)
	objects, _ := preview["objects"].([]any)
	if len(receipts) != 1 || len(objects) != 1 {
		t.Fatalf("preview must list one receipt and one body: %v", preview)
	}
	report, _ := preview["report"].(map[string]any)
	if n, _ := report["removed_objects"].(float64); n != 0 {
		t.Fatalf("preview must report zero executed removals, got %v", report)
	}
	if objectCount(t, s) != 2 {
		t.Fatal("preview must not delete bodies")
	}

	status, committed := s.postSweep(t, map[string]any{
		"keep": 1, "min_age_ms": 0, "commit": true, "state_token": token,
		"receipts": receipts, "objects": objects,
	})
	if status != http.StatusOK {
		t.Fatalf("commit status %d: %v", status, committed)
	}
	if n, _ := committed["removed_objects"].(float64); n != 1 {
		t.Fatalf("commit should remove one object: %v", committed)
	}
	if objectCount(t, s) != 1 {
		t.Fatal("commit should leave exactly one body")
	}
}

// A commit without a token, or one that also sets dry_run, is rejected.
func TestSweepCommitRequiresTokenAndForbidsDryRun(t *testing.T) {
	s := testService(t)
	installVersion(t, s, "main", 1, []byte("old-body"))
	installVersion(t, s, "main", 2, []byte("new-body"))

	if status, _ := s.postSweep(t, map[string]any{"keep": 1, "commit": true}); status != http.StatusBadRequest {
		t.Fatalf("tokenless commit status = %d, want 400", status)
	}
	status, _ := s.postSweep(t, map[string]any{"keep": 1, "commit": true, "dry_run": true, "state_token": "x"})
	if status != http.StatusBadRequest {
		t.Fatalf("dry_run commit status = %d, want 400", status)
	}
	if objectCount(t, s) != 2 {
		t.Fatal("rejected commits must leave the disk unchanged")
	}
}

// If a read lease opens after the preview, the echoed token no longer
// matches and the commit returns 409 without deleting anything.
func TestSweepCommitConflictsAfterLeaseChange(t *testing.T) {
	s := testService(t)
	old := installVersion(t, s, "main", 1, []byte("old-body"))
	installVersion(t, s, "main", 2, []byte("new-body"))

	_, preview := s.postSweep(t, map[string]any{"keep": 1, "min_age_ms": 0})
	token, _ := preview["state_token"].(string)
	receipts, _ := preview["receipts"].([]any)
	objects, _ := preview["objects"].([]any)

	lease, err := s.store.Borrow("main", old.Generation)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()

	status, reply := s.postSweep(t, map[string]any{
		"keep": 1, "min_age_ms": 0, "commit": true, "state_token": token,
		"receipts": receipts, "objects": objects,
	})
	if status != http.StatusConflict {
		t.Fatalf("stale commit status = %d, want 409: %v", status, reply)
	}
	if code, _ := reply["code"].(string); code != "conflict" {
		t.Fatalf("expected conflict error code, got %v", reply)
	}
	if objectCount(t, s) != 2 {
		t.Fatal("a stale commit must not remove any body")
	}
}

// Reusing a token after the underlying state changed through another
// sweep is refused; the operator has to preview again.
func TestSweepCommitRejectsReusedToken(t *testing.T) {
	s := testService(t)
	installVersion(t, s, "main", 1, []byte("old-body"))
	installVersion(t, s, "main", 2, []byte("new-body"))

	_, first := s.postSweep(t, map[string]any{"keep": 1, "min_age_ms": 0})
	token, _ := first["state_token"].(string)
	receipts, _ := first["receipts"].([]any)
	objects, _ := first["objects"].([]any)

	// A direct one-shot sweep advances the store underneath the token.
	if _, err := s.store.Sweep(time.Now(), disk.SweepOptions{Keep: 1, MinAge: 0, DeleteLimit: 128}); err != nil {
		t.Fatal(err)
	}
	status, reply := s.postSweep(t, map[string]any{
		"keep": 1, "min_age_ms": 0, "commit": true, "state_token": token,
		"receipts": receipts, "objects": objects,
	})
	if status != http.StatusConflict {
		t.Fatalf("reused token status = %d, want 409: %v", status, reply)
	}
}
