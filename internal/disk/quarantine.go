package disk

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"cachequorum/internal/contract"
)

// QuarantineMarker records a content object whose stored bytes failed a
// full digest verification. A quarantined digest can never be borrowed,
// reported present, or reused by a refresh until a freshly verified body
// replaces it. Markers survive process restarts.
type QuarantineMarker struct {
	Digest    string    `json:"digest"`
	Size      int64     `json:"size"`
	At        time.Time `json:"at"`
	Reason    string    `json:"reason"`
	Key       string    `json:"key,omitempty"`
	BytesRead int64     `json:"bytes_read,omitempty"`
}

func (s *Store) quarantineDir() string { return filepath.Join(s.root, "quarantine") }

func (s *Store) quarantinePath(digest string) string {
	return filepath.Join(s.quarantineDir(), digest+".bad")
}

func (s *Store) loadQuarantine() error {
	entries, err := os.ReadDir(s.quarantineDir())
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".bad") {
			continue
		}
		var marker QuarantineMarker
		if err := contract.ReadJSON(filepath.Join(s.quarantineDir(), entry.Name()), receiptLimit, &marker); err != nil {
			return fmt.Errorf("quarantine %s: %w", entry.Name(), err)
		}
		if !contract.ValidDigest(marker.Digest) || marker.At.IsZero() {
			return fmt.Errorf("%w: invalid quarantine marker %s", contract.ErrCorrupt, entry.Name())
		}
		if s.quarantine[marker.Digest] == nil {
			s.quarantine[marker.Digest] = &marker
		}
	}
	return nil
}

// Quarantined reports whether a content object is currently isolated.
func (s *Store) Quarantined(digest string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.quarantine[digest] != nil
}

// Quarantine isolates a content object after its bytes failed verification.
// The object is moved out of the serving directory so every key sharing the
// content-addressed body fails to borrow it. The operation is idempotent.
func (s *Store) Quarinate(digest string, size int64, reason, key string, bytesRead int64) error {
	if !contract.ValidDigest(digest) {
		return fmt.Errorf("%w: invalid digest", contract.ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.quarantineLocked(digest, size, reason, key, bytesRead)
}

func (s *Store) quarantineLocked(digest string, size int64, reason, key string, bytesRead int64) error {
	if s.quarantine[digest] != nil {
		// Already isolated: make sure a re-decayed replacement is gone too.
		if err := os.Remove(s.object(digest)); err != nil && !contract.IsMissing(err) {
			return err
		}
		return contract.SyncDir(s.objects())
	}
	marker := QuarantineMarker{Digest: digest, Size: size, At: time.Now().UTC(), Reason: reason, Key: key, BytesRead: bytesRead}
	if err := contract.WriteJSON(s.quarantinePath(digest), marker); err != nil {
		return err
	}
	if err := contract.SyncDir(s.quarantineDir()); err != nil {
		return err
	}
	// Move the bad bytes out of the serving pool immediately: Present() must
	// report false so a refresh fetches a verified replacement instead of
	// reusing the corrupt object, and no key can borrow it.
	if err := os.Remove(s.object(digest)); err != nil && !contract.IsMissing(err) {
		return err
	}
	if err := contract.SyncDir(s.objects()); err != nil {
		return err
	}
	s.quarantine[digest] = &marker
	return nil
}

// releaseQuarantine removes an isolation marker once a freshly verified body
// has been installed for the digest. Only a successful verification can lift
// the quarantine; the bad bytes themselves never re-enter the object pool.
func (s *Store) releaseQuarantineLocked(digest string) error {
	if s.quarantine[digest] == nil {
		return nil
	}
	if err := os.Remove(s.quarantinePath(digest)); err != nil && !contract.IsMissing(err) {
		return err
	}
	if err := contract.SyncDir(s.quarantineDir()); err != nil {
		return err
	}
	delete(s.quarantine, digest)
	return nil
}

// QuarantinePage lists the currently isolated content objects.
func (s *Store) QuarantinePage() []QuarantineMarker {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]QuarantineMarker, 0, len(s.quarantine))
	for _, marker := range s.quarantine {
		out = append(out, *marker)
	}
	return out
}
