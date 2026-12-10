package disk

import (
	"errors"
	"fmt"
	"io"
	"os"

	"cachequorum/internal/contract"
)

type Staged struct {
	store *Store
	meta  contract.Artifact
	path  string
}

func (s *Store) Stage(meta contract.Artifact, r io.Reader) (*Staged, int64, error) {
	if err := meta.Check(); err != nil {
		return nil, 0, err
	}
	f, err := os.CreateTemp(s.stageDir(), ".incoming-")
	if err != nil {
		return nil, 0, err
	}
	n, err := meta.CopyVerified(f, r)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		_ = os.Remove(f.Name())
		return nil, n, err
	}
	return &Staged{store: s, meta: meta, path: f.Name()}, n, nil
}
func (f *Staged) Close() error {
	if f == nil || f.path == "" {
		return nil
	}
	err := os.Remove(f.path)
	if contract.IsMissing(err) {
		return nil
	}
	return err
}
func (s *Store) checkInstall(v contract.Version) (*keyState, error) {
	state := s.keys[v.Key]
	if state == nil {
		if len(s.keys) >= s.maxKeys {
			return nil, fmt.Errorf("%w: cache key budget reached", contract.ErrLimit)
		}
		state = &keyState{versions: make(map[uint64]contract.Version)}
	}
	old := state.current
	if old.Generation > v.Generation || old.Generation == v.Generation && !old.SameVersion(v.Artifact) {
		return nil, fmt.Errorf("%w: candidate contradicts current generation", contract.ErrConflict)
	}
	if old.Generation == v.Generation && v.Verified.Before(old.Verified) {
		return nil, fmt.Errorf("%w: verification preceded current receipt", contract.ErrConflict)
	}
	return state, nil
}
func (s *Store) ensureObject(v contract.Version, file *Staged) error {
	if s.present(v.Artifact) {
		return nil
	}
	if file == nil {
		return fmt.Errorf("%w: body not installed", contract.ErrMissing)
	}
	stats, err := s.scanObjects()
	if err != nil {
		return err
	}
	replaced := stats[v.Digest]
	if totalBytes(stats)-replaced+v.Size > s.maxBytes {
		return fmt.Errorf("%w: disk byte budget", contract.ErrLimit)
	}
	if s.pinned[v.Digest] > 0 {
		return fmt.Errorf("%w: previous body still has readers", contract.ErrConflict)
	}
	if err := os.Rename(file.path, s.object(v.Digest)); err != nil {
		return err
	}
	if err := contract.SyncDir(s.objects()); err != nil {
		return err
	}
	// The staged body passed full digest verification before reaching here.
	// Only a freshly verified replacement may lift the quarantine for this digest.
	return s.releaseQuarantineLocked(v.Digest)
}
func (s *Store) Install(v contract.Version, file *Staged) error {
	if err := v.Check(); err != nil {
		return err
	}
	if file != nil && (file.store != s || !file.meta.SameVersion(v.Artifact)) {
		return fmt.Errorf("%w: staging identity mismatch", contract.ErrConflict)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	state, err := s.checkInstall(v)
	if err != nil {
		return err
	}
	if err := s.ensureObject(v, file); err != nil {
		return err
	}
	if err := os.MkdirAll(s.keyDir(v.Key), 0700); err != nil {
		return err
	}
	if err := contract.SyncDir(s.catalog()); err != nil {
		return err
	}
	if old := state.current; old.Generation != 0 && old.Generation < v.Generation {
		if err := saveRecord(s.receipt(old.Artifact), old); err != nil {
			return err
		}
		if err := contract.SyncDir(s.keyDir(v.Key)); err != nil {
			return err
		}
	}
	if err := saveRecord(s.head(v.Key), v); err != nil {
		return err
	}
	state.current = v.Clone()
	state.versions[v.Generation] = state.current
	s.keys[v.Key] = state
	return contract.SyncDir(s.keyDir(v.Key))
}
