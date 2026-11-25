package policy

import (
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"time"

	"cachequorum/internal/contract"
)

const journalFormat = 1

type journal struct {
	Format    int        `json:"format"`
	Snapshots []Snapshot `json:"snapshots"`
}
type Manager struct {
	mu        sync.RWMutex
	path      string
	sources   int
	snapshots []Snapshot
	watch     chan struct{}
}

func Open(path string, sources int, now time.Time) (*Manager, error) {
	m := &Manager{path: path, sources: sources, watch: make(chan struct{})}
	var j journal
	err := contract.ReadJSON(path, 1<<20, &j)
	if contract.IsMissing(err) {
		s := Snapshot{Revision: 1, Applied: now.UTC(), Settings: Defaults(), Rules: []Rule{}}
		if err := s.check(sources); err != nil {
			return nil, err
		}
		if err := m.persist([]Snapshot{s}); err != nil {
			return nil, err
		}
		return m, nil
	}
	if err != nil {
		return nil, err
	}
	if j.Format != journalFormat || len(j.Snapshots) == 0 || len(j.Snapshots) > MaxHistory {
		return nil, fmt.Errorf("%w: invalid policy journal", contract.ErrCorrupt)
	}
	for i := range j.Snapshots {
		s := &j.Snapshots[i]
		if err := s.check(sources); err != nil {
			return nil, err
		}
		s.order()
		if i > 0 && s.Revision-1 != j.Snapshots[i-1].Revision {
			return nil, fmt.Errorf("%w: policy journal revision gap", contract.ErrCorrupt)
		}
	}
	m.snapshots = j.Snapshots
	return m, nil
}
func (m *Manager) persist(snapshots []Snapshot) error {
	if err := contract.WriteJSON(m.path, journal{Format: journalFormat, Snapshots: snapshots}); err != nil {
		return err
	}
	m.snapshots = snapshots
	close(m.watch)
	m.watch = make(chan struct{})
	return contract.SyncDir(filepath.Dir(m.path))
}
func (m *Manager) current() Snapshot { return m.snapshots[len(m.snapshots)-1] }
func (m *Manager) Current() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.current().clone()
}
func (m *Manager) Resolve(key string) (uint64, Settings, string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s := m.current()
	settings, prefix := s.Match(key)
	return s.Revision, settings, prefix
}
func (m *Manager) Watch() (Snapshot, <-chan struct{}) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.current().clone(), m.watch
}
func (m *Manager) History(after uint64, limit int) []Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]Snapshot, 0, min(len(m.snapshots), limit))
	for _, s := range m.snapshots {
		if s.Revision > after && len(result) < limit {
			result = append(result, s.clone())
		}
	}
	return result
}
func (m *Manager) compare(rev uint64) error {
	current := m.current().Revision
	if rev != current {
		return fmt.Errorf("%w: current policy revision %d", contract.ErrConflict, current)
	}
	if current == math.MaxUint64 {
		return fmt.Errorf("%w: policy revision exhausted", contract.ErrLimit)
	}
	return nil
}
func (m *Manager) commit(s Snapshot, now time.Time, note string) (Snapshot, error) {
	s.Revision = m.current().Revision + 1
	s.Applied = now.UTC()
	s.Note = note
	if err := s.check(m.sources); err != nil {
		return Snapshot{}, err
	}
	s.order()
	start := max(0, len(m.snapshots)-MaxHistory+1)
	history := append(append([]Snapshot(nil), m.snapshots[start:]...), s)
	if err := m.persist(history); err != nil {
		return Snapshot{}, err
	}
	return s.clone(), nil
}
func (m *Manager) Apply(c Change, now time.Time) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.compare(c.IfRevision); err != nil {
		return Snapshot{}, err
	}
	s := m.current().clone()
	s.Settings = c.Patch.Apply(s.Settings)
	if c.Rules != nil {
		s.Rules = make([]Rule, len(*c.Rules))
		for i, r := range *c.Rules {
			s.Rules[i] = r.clone()
		}
	}
	return m.commit(s, now, c.Note)
}
func (m *Manager) Rollback(c Undo, now time.Time) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.compare(c.IfRevision); err != nil {
		return Snapshot{}, err
	}
	for _, s := range m.snapshots {
		if s.Revision == c.FromRevision {
			return m.commit(s.clone(), now, c.Note)
		}
	}
	return Snapshot{}, fmt.Errorf("%w: requested policy revision not retained", contract.ErrMissing)
}
