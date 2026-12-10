package disk

import (
	"fmt"

	"cachequorum/internal/contract"
)

// PromoteObject moves a verified staged body into the content-addressed object
// pool as objects/<digest>.blob. The body identity is the staged artifact's
// size and SHA-256; the key and generation coordinates are irrelevant because
// one identical body may back many keys and generations.
//
// It is idempotent: when the object is already present with the matching size
// nothing is renamed. The store mutex serializes promotion against receipt
// installation, sweeps and leases.
func (s *Store) PromoteObject(file *Staged) error {
	if file == nil || file.path == "" {
		return fmt.Errorf("%w: missing staged body", contract.ErrMissing)
	}
	if err := file.meta.Check(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.present(file.meta) {
		return nil
	}
	return s.ensureObject(contract.Version{Artifact: file.meta}, file)
}
