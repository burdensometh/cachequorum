package disk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"cachequorum/internal/contract"
)

func corruptBlob(t *testing.T, s *Store, digest string) {
	t.Helper()
	path := s.object(digest)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) == 0 {
		t.Fatal("cannot corrupt empty body")
	}
	data[0] ^= 0xFF
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

// TestQuarantineIsolatesSharedBody proves that once a content object fails
// verification, every key whose receipt points at that content-addressed body
// is blocked from borrowing it, and the block persists across reopening.
func TestQuarantineIsolatesSharedBody(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	shared := bytes.Repeat([]byte("shared-digest-"), 1024)
	v1 := put(t, s, "alpha", 1, shared)
	put(t, s, "bravo", 1, shared)
	if !s.Present(v1.Artifact) {
		t.Fatal("shared body should be present before corruption")
	}

	corruptBlob(t, s, v1.Digest)

	// Inspection detects the equal-length damage and isolates the object.
	report, err := s.Inspect(context.Background(), "alpha", 1)
	if err != nil {
		t.Fatal(err)
	}
	if report.Result != "corrupt" {
		t.Fatalf("expected corrupt, got %q", report.Result)
	}
	if !s.Quarantined(v1.Digest) {
		t.Fatal("digest not quarantined after failed inspection")
	}
	if s.Present(v1.Artifact) {
		t.Fatal("quarantined body still reported present")
	}
	if _, err := os.Stat(s.object(v1.Digest)); !os.IsNotExist(err) {
		t.Fatal("quarantined blob not removed from serving directory")
	}
	if _, err := os.Stat(s.quarantinePath(v1.Digest)); err != nil {
		t.Fatalf("quarantine marker missing: %v", err)
	}

	// Both keys sharing the body now fail to borrow.
	for _, key := range []string{"alpha", "bravo"} {
		if _, err := s.Borrow(key, 0); !errors.Is(err, contract.ErrCorrupt) {
			t.Fatalf("key %s borrow after quarantine: %v", key, err)
		}
	}

	// The isolation survives a process restart via the persisted marker.
	s2, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	if !s2.Quarantined(v1.Digest) {
		t.Fatal("quarantine state lost across reopen")
	}
	if _, err := s2.Borrow("bravo", 0); !errors.Is(err, contract.ErrCorrupt) {
		t.Fatalf("bravo borrow after reopen: %v", err)
	}
	if markers := s2.QuarantinePage(); len(markers) != 1 || markers[0].Digest != v1.Digest {
		t.Fatalf("unexpected quarantine page: %+v", markers)
	}
}

// TestVerifiedInstallReleasesQuarantine ensures only a freshly verified body
// can lift the isolation, after which the key is readable again.
func TestVerifiedInstallReleasesQuarantine(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("restore-"), 2048)
	v := put(t, s, "alpha", 1, body)
	corruptBlob(t, s, v.Digest)
	if err := s.Quarinate(v.Digest, v.Size, "test", "alpha", int64(len(body))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Borrow("alpha", 0); !errors.Is(err, contract.ErrCorrupt) {
		t.Fatalf("expected corrupt borrow, got %v", err)
	}

	// A verified staged replacement for the same digest installs and releases.
	staged, _, err := s.Stage(v.Artifact, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	v.Verified = time.Now().UTC()
	if err := s.Install(v, staged); err != nil {
		t.Fatal(err)
	}
	if s.Quarantined(v.Digest) {
		t.Fatal("quarantine not released after verified install")
	}
	if _, err := os.Stat(s.quarantinePath(v.Digest)); !os.IsNotExist(err) {
		t.Fatal("quarantine marker left behind after release")
	}
	lease, err := s.Borrow("alpha", 0)
	if err != nil {
		t.Fatalf("borrow after restore: %v", err)
	}
	data, err := io.ReadAll(lease.Reader(0, v.Size))
	lease.Close()
	if err != nil || !bytes.Equal(data, body) {
		t.Fatalf("restored body mismatch: %d %v", len(data), err)
	}
}

// TestVerifyPresentRejectsEqualLengthCorruption guards the core fix: presence
// and size are not enough, the digest must be recomputed and mismatch isolated.
func TestVerifyPresentRejectsEqualLengthCorruption(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("hash-me-"), 4096)
	v := put(t, s, "alpha", 1, body)
	if err := s.VerifyPresent(v.Artifact); err != nil {
		t.Fatalf("clean body failed verification: %v", err)
	}
	corruptBlob(t, s, v.Digest)
	err = s.VerifyPresent(v.Artifact)
	if !errors.Is(err, contract.ErrCorrupt) {
		t.Fatalf("expected corrupt error, got %v", err)
	}
	if !s.Quarantined(v.Digest) {
		t.Fatal("VerifyPresent did not quarantine the corrupt object")
	}
}
