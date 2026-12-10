package disk

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"cachequorum/internal/contract"
)

const (
	schemaVersion = 1
	receiptLimit  = 8192
)

type record struct {
	Format  int              `json:"format"`
	Version contract.Version `json:"version"`
}
type keyState struct {
	current  contract.Version
	versions map[uint64]contract.Version
}
type versionID struct {
	key        string
	generation uint64
}
type Store struct {
	root       string
	mu         sync.Mutex
	keys       map[string]*keyState
	pinned     map[string]int
	readers    map[versionID]int
	quarantine map[string]*QuarantineMarker
	maxBytes   int64
	maxKeys    int
}

func Open(root string, maxBytes int64, maxKeys int) (*Store, error) {
	if maxBytes < contract.MaxObject || maxKeys < 1 {
		return nil, fmt.Errorf("%w: disk budget must fit one supported artifact", contract.ErrInvalid)
	}
	s := &Store{root: root, keys: make(map[string]*keyState), pinned: make(map[string]int),
		readers: make(map[versionID]int), quarantine: make(map[string]*QuarantineMarker),
		maxBytes: maxBytes, maxKeys: maxKeys}
	for _, dir := range []string{s.root, s.objects(), s.catalog(), s.stageDir(), s.quarantineDir()} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
	}
	if err := s.recover(); err != nil {
		return nil, err
	}
	if err := s.loadQuarantine(); err != nil {
		return nil, err
	}
	return s, nil
}
func (s *Store) objects() string             { return filepath.Join(s.root, "objects") }
func (s *Store) catalog() string             { return filepath.Join(s.root, "catalog") }
func (s *Store) stageDir() string            { return filepath.Join(s.root, "staging") }
func (s *Store) object(digest string) string { return filepath.Join(s.objects(), digest+".blob") }
func (s *Store) keyDir(key string) string    { return filepath.Join(s.catalog(), key) }
func (s *Store) head(key string) string      { return filepath.Join(s.keyDir(key), "head.json") }
func (s *Store) receipt(a contract.Artifact) string {
	return filepath.Join(s.keyDir(a.Key), a.FileLabel()+".json")
}
func (s *Store) Current(key string) (contract.Version, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.keys[key]
	if state == nil || state.current.Generation == 0 {
		return contract.Version{}, false
	}
	return state.current.Clone(), true
}
func (s *Store) present(a contract.Artifact) bool {
	if s.quarantine[a.Digest] != nil {
		return false
	}
	st, err := os.Stat(s.object(a.Digest))
	return err == nil && st.Mode().IsRegular() && st.Size() == a.Size
}
func (s *Store) Present(a contract.Artifact) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.present(a)
}
func loadRecord(path string) (contract.Version, error) {
	var rec record
	if err := contract.ReadJSON(path, receiptLimit, &rec); err != nil {
		return contract.Version{}, err
	}
	if rec.Format != schemaVersion {
		return contract.Version{}, fmt.Errorf("unsupported receipt version %d", rec.Format)
	}
	if err := rec.Version.Check(); err != nil {
		return contract.Version{}, err
	}
	return rec.Version, nil
}
func saveRecord(path string, v contract.Version) error {
	return contract.WriteJSON(path, record{Format: schemaVersion, Version: v})
}
