package disk

import (
	"errors"
	"os"
	"sort"
	"strings"
	"time"

	"cachequorum/internal/contract"
)

type SweepOptions struct {
	Prefix      string
	Keep        int
	MinAge      time.Duration
	DeleteLimit int
	DryRun      bool
}
type SweepReport struct {
	EligibleReceipts   int   `json:"eligible_receipts"`
	RemovedReceipts    int   `json:"removed_receipts"`
	ReclaimableObjects int   `json:"reclaimable_objects"`
	ReclaimableBytes   int64 `json:"reclaimable_bytes"`
	RemovedObjects     int   `json:"removed_objects"`
	RemovedBytes       int64 `json:"removed_bytes"`
	DeferredReaders    int   `json:"deferred_readers"`
}

func (s *Store) retired(key string, state *keyState, now time.Time, o SweepOptions, report *SweepReport) []contract.Version {
	pool := make([]contract.Version, 0, len(state.versions))
	for gen, v := range state.versions {
		if gen != state.current.Generation {
			pool = append(pool, v)
		}
	}
	sort.Slice(pool, func(i, j int) bool { return pool[i].Generation > pool[j].Generation })
	keep := min(len(pool), max(0, o.Keep-1))
	eligible := make([]contract.Version, 0, len(pool)-keep)
	for _, v := range pool[keep:] {
		if v.Age(now) < o.MinAge {
			continue
		}
		if s.readers[versionID{key: key, generation: v.Generation}] > 0 {
			report.DeferredReaders++
			continue
		}
		eligible = append(eligible, v)
	}
	return eligible
}
func (s *Store) dropReceipts(state *keyState, versions []contract.Version, report *SweepReport) error {
	for _, v := range versions {
		err := os.Remove(s.receipt(v.Artifact))
		if err != nil && !contract.IsMissing(err) {
			return err
		}
		delete(state.versions, v.Generation)
		report.RemovedReceipts++
	}
	return nil
}
func (s *Store) Sweep(now time.Time, o SweepOptions) (SweepReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	report := SweepReport{}
	keys := make([]string, 0, len(s.keys))
	for key := range s.keys {
		if strings.HasPrefix(key, o.Prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	projected := make(map[versionID]struct{})
	for _, key := range keys {
		state := s.keys[key]
		versions := s.retired(key, state, now, o, &report)
		report.EligibleReceipts += len(versions)
		if o.DryRun {
			for _, v := range versions {
				projected[versionID{key, v.Generation}] = struct{}{}
			}
			continue
		}
		n := min(len(versions), max(0, o.DeleteLimit-report.RemovedReceipts))
		if n == 0 {
			continue
		}
		err := s.dropReceipts(state, versions[:n], &report)
		if err := errors.Join(err, contract.SyncDir(s.keyDir(key))); err != nil {
			return report, err
		}
	}
	roots := s.projectedRoots(projected)
	err := s.reclaim(roots, o, &report)
	return report, err
}
func (s *Store) projectedRoots(excluded map[versionID]struct{}) map[string]struct{} {
	if len(excluded) == 0 {
		return s.roots()
	}
	result := make(map[string]struct{})
	for digest := range s.pinned {
		result[digest] = struct{}{}
	}
	for key, state := range s.keys {
		for gen, v := range state.versions {
			if _, skip := excluded[versionID{key, gen}]; !skip {
				result[v.Digest] = struct{}{}
			}
		}
	}
	return result
}
func (s *Store) reclaim(live map[string]struct{}, o SweepOptions, report *SweepReport) error {
	objects, err := s.scanObjects()
	if err != nil {
		return err
	}
	candidates := make([]string, 0)
	for digest, size := range objects {
		if _, ok := live[digest]; !ok {
			candidates = append(candidates, digest)
			report.ReclaimableObjects++
			report.ReclaimableBytes += size
		}
	}
	if o.DryRun {
		return nil
	}
	sort.Strings(candidates)
	for _, digest := range candidates[:min(len(candidates), o.DeleteLimit)] {
		if err := os.Remove(s.object(digest)); err != nil && !contract.IsMissing(err) {
			return err
		}
		report.RemovedObjects++
		report.RemovedBytes += objects[digest]
	}
	if report.RemovedObjects > 0 {
		return contract.SyncDir(s.objects())
	}
	return nil
}
