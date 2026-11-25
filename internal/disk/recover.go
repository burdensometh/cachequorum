package disk

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"cachequorum/internal/contract"
)

func (s *Store) recover() error {
	dirs, err := os.ReadDir(s.catalog())
	if err != nil {
		return err
	}
	for _, dir := range dirs {
		name := dir.Name()
		if !dir.IsDir() || contract.Key(name) != nil {
			continue
		}
		state, err := s.readKey(name)
		if err != nil {
			return fmt.Errorf("open catalog key %s: %w", name, err)
		}
		if len(state.versions) > 0 || state.current.Generation != 0 {
			s.keys[name] = state
		}
	}
	return purgeTemporary(s.stageDir(), ".incoming-")
}
func (s *Store) readKey(name string) (*keyState, error) {
	home := s.keyDir(name)
	if err := purgeTemporary(home, ".pending-"); err != nil {
		return nil, err
	}
	lists, err := os.ReadDir(home)
	if err != nil {
		return nil, err
	}
	state := &keyState{versions: make(map[uint64]contract.Version)}
	head, err := loadRecord(s.head(name))
	if contract.IsMissing(err) {
		return state, nil
	}
	if err != nil {
		return nil, err
	}
	if head.Key != name {
		return nil, fmt.Errorf("%w: head names a different key", contract.ErrCorrupt)
	}
	state.versions[head.Generation] = head
	state.current = head
	for _, entry := range lists {
		if !strings.HasSuffix(entry.Name(), ".json") || entry.Name() == "head.json" || entry.IsDir() {
			continue
		}
		path := filepath.Join(home, entry.Name())
		v, err := loadRecord(path)
		if err != nil {
			return nil, fmt.Errorf("receipt %s: %w", entry.Name(), err)
		}
		if v.Key != name || v.FileLabel()+".json" != entry.Name() {
			return nil, fmt.Errorf("%w: mismatched receipt %s", contract.ErrCorrupt, entry.Name())
		}
		if v.Generation == head.Generation && !v.SameVersion(head.Artifact) {
			return nil, fmt.Errorf("%w: mismatched head and receipt", contract.ErrCorrupt)
		}
		if v.Generation < head.Generation {
			state.versions[v.Generation] = v
		} else if v.Generation > head.Generation {
			if err := os.Remove(path); err != nil {
				return nil, err
			}
		}
	}
	return state, nil
}
func purgeTemporary(dir, prefix string) error {
	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, f := range files {
		if f.Type().IsRegular() && strings.HasPrefix(f.Name(), prefix) {
			if err := os.Remove(filepath.Join(dir, f.Name())); err != nil && !contract.IsMissing(err) {
				return err
			}
		}
	}
	return nil
}
