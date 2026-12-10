package disk

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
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

// ReceiptRemoval names one catalog receipt that a sweep would drop.
type ReceiptRemoval struct {
	Key        string `json:"key"`
	Generation uint64 `json:"generation"`
	Digest     string `json:"sha256"`
}

// ObjectRemoval names one content-addressed body whose last reference
// disappears in the same plan, together with the space it occupies.
type ObjectRemoval struct {
	Digest string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

// SweepPlan is an immutable, read-only description of exactly one sweep.
// It never reflects partial execution: a commit either applies the whole
// plan or refuses because the cache state changed underneath it.
type SweepPlan struct {
	Options            SweepOptions     `json:"options"`
	StateToken         string           `json:"state_token"`
	EligibleReceipts   int              `json:"eligible_receipts"`
	DeferredReaders    int              `json:"deferred_readers"`
	Receipts           []ReceiptRemoval `json:"receipts"`
	Objects            []ObjectRemoval  `json:"objects"`
	RemovedReceipts    int              `json:"removed_receipts"`
	RemovedObjects     int              `json:"removed_objects"`
	RemovedBytes       int64            `json:"removed_bytes"`
	ReclaimableObjects int              `json:"reclaimable_objects"`
	ReclaimableBytes   int64            `json:"reclaimable_bytes"`
}

type SweepReport struct {
	EligibleReceipts   int   `json:"eligible_receipts"`
	RemovedReceipts    int   `json:"removed_receipts"`
	ReclaimableObjects int   `json:"reclaimable_objects"`
	ReclaimableBytes   int64 `json:"reclaimable_bytes"`
	RemovedObjects     int   `json:"removed_objects"`
	RemovedBytes       int64 `json:"removed_bytes"`
	DeferredReaders    int   `json:"deferred_readers"`
	Stale              bool  `json:"stale,omitempty"`
}

func (s *Store) retired(key string, state *keyState, now time.Time, o SweepOptions, deferred *int) []contract.Version {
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
			*deferred++
			continue
		}
		eligible = append(eligible, v)
	}
	return eligible
}

// stateFingerprint hashes every fact that can change a sweep decision:
// the retained receipts, the current generation per key, the bodies
// present on disk and the active read leases. Any install, lease change
// or concurrent sweep changes the token and invalidates an older plan.
func (s *Store) stateFingerprint(objects map[string]int64) string {
	h := sha256.New()
	keys := make([]string, 0, len(s.keys))
	for key := range s.keys {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		state := s.keys[key]
		fmt.Fprintf(h, "key %s head %d\n", key, state.current.Generation)
		gens := make([]uint64, 0, len(state.versions))
		for gen := range state.versions {
			gens = append(gens, gen)
		}
		sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })
		for _, gen := range gens {
			v := state.versions[gen]
			fmt.Fprintf(h, "ver %s %d %s %d\n", key, gen, v.Digest, v.Size)
		}
	}
	digests := make([]string, 0, len(objects))
	for digest := range objects {
		digests = append(digests, digest)
	}
	sort.Strings(digests)
	for _, digest := range digests {
		fmt.Fprintf(h, "obj %s %d\n", digest, objects[digest])
	}
	leases := make([]versionID, 0, len(s.readers))
	for id := range s.readers {
		leases = append(leases, id)
	}
	sort.Slice(leases, func(i, j int) bool {
		if leases[i].key != leases[j].key {
			return leases[i].key < leases[j].key
		}
		return leases[i].generation < leases[j].generation
	})
	for _, id := range leases {
		fmt.Fprintf(h, "lease %s %d %d\n", id.key, id.generation, s.readers[id])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// PreviewSweep computes exactly what would be removed without touching
// the disk. The receipt limit is applied first; a shared body counts as
// reclaimable only when the last receipt referencing it is among the
// receipts this plan actually drops.
func (s *Store) PreviewSweep(now time.Time, o SweepOptions) (SweepPlan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buildPlan(now, o)
}

func (s *Store) buildPlan(now time.Time, o SweepOptions) (SweepPlan, error) {
	plan := SweepPlan{Options: o, Receipts: make([]ReceiptRemoval, 0), Objects: make([]ObjectRemoval, 0)}
	keys := make([]string, 0, len(s.keys))
	for key := range s.keys {
		if strings.HasPrefix(key, o.Prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	eligible := make([]contract.Version, 0)
	for _, key := range keys {
		eligible = append(eligible, s.retired(key, s.keys[key], now, o, &plan.DeferredReaders)...)
	}
	plan.EligibleReceipts = len(eligible)

	// The limit caps receipts removed in this run; later receipts stay
	// behind and keep their shared bodies reachable.
	dropCount := min(len(eligible), max(0, o.DeleteLimit))
	dropped := make(map[versionID]struct{}, dropCount)
	for _, v := range eligible[:dropCount] {
		plan.Receipts = append(plan.Receipts, ReceiptRemoval{Key: v.Key, Generation: v.Generation, Digest: v.Digest})
		dropped[versionID{key: v.Key, generation: v.Generation}] = struct{}{}
	}

	objects, err := s.scanObjects()
	if err != nil {
		return SweepPlan{}, err
	}
	plan.StateToken = s.stateFingerprint(objects)

	// Roots surviving after the dropped receipts are removed: every
	// retained receipt plus every body pinned by an open lease.
	surviving := make(map[string]struct{})
	for digest := range s.pinned {
		surviving[digest] = struct{}{}
	}
	for key, state := range s.keys {
		for gen, v := range state.versions {
			if _, skip := dropped[versionID{key: key, generation: gen}]; !skip {
				surviving[v.Digest] = struct{}{}
			}
		}
	}

	// Every body absent from the surviving set is unreferenced once the
	// plan's receipts disappear, hence reclaimable by this same plan.
	candidates := make([]string, 0)
	for digest := range objects {
		if _, ok := surviving[digest]; ok {
			continue
		}
		candidates = append(candidates, digest)
		plan.ReclaimableObjects++
		plan.ReclaimableBytes += objects[digest]
	}
	sort.Strings(candidates)
	for _, digest := range candidates {
		plan.Objects = append(plan.Objects, ObjectRemoval{Digest: digest, Bytes: objects[digest]})
	}

	plan.RemovedReceipts = len(plan.Receipts)
	plan.RemovedObjects = len(plan.Objects)
	for _, obj := range plan.Objects {
		plan.RemovedBytes += obj.Bytes
	}
	return plan, nil
}

func planReport(plan SweepPlan) SweepReport {
	return SweepReport{
		EligibleReceipts:   plan.EligibleReceipts,
		RemovedReceipts:    plan.RemovedReceipts,
		ReclaimableObjects: plan.ReclaimableObjects,
		ReclaimableBytes:   plan.ReclaimableBytes,
		RemovedObjects:     plan.RemovedObjects,
		RemovedBytes:       plan.RemovedBytes,
		DeferredReaders:    plan.DeferredReaders,
	}
}

// validatePlan proves a plan can only touch retired receipts and
// unreferenced bodies before any mutation runs. It runs under the store
// lock, so it also rejects a hand-crafted plan that names the current
// head generation, a still-referenced body or an invalid path segment.
func (s *Store) validatePlan(plan SweepPlan) error {
	dropping := make(map[versionID]struct{}, len(plan.Receipts))
	for _, r := range plan.Receipts {
		if contract.Key(r.Key) != nil || !contract.ValidDigest(r.Digest) {
			return fmt.Errorf("%w: invalid receipt in sweep plan", contract.ErrInvalid)
		}
		state := s.keys[r.Key]
		if state == nil {
			return fmt.Errorf("%w: receipt %s generation %d vanished", contract.ErrConflict, r.Key, r.Generation)
		}
		if r.Generation == state.current.Generation {
			return fmt.Errorf("%w: sweep cannot remove the current %s generation", contract.ErrInvalid, r.Key)
		}
		v, ok := state.versions[r.Generation]
		if !ok || v.Digest != r.Digest {
			return fmt.Errorf("%w: receipt %s generation %d changed", contract.ErrConflict, r.Key, r.Generation)
		}
		dropping[versionID{key: r.Key, generation: r.Generation}] = struct{}{}
	}
	surviving := make(map[string]struct{})
	for digest := range s.pinned {
		surviving[digest] = struct{}{}
	}
	for key, state := range s.keys {
		for gen, v := range state.versions {
			if _, gone := dropping[versionID{key: key, generation: gen}]; !gone {
				surviving[v.Digest] = struct{}{}
			}
		}
	}
	for _, obj := range plan.Objects {
		if !contract.ValidDigest(obj.Digest) || obj.Bytes < 0 {
			return fmt.Errorf("%w: invalid object in sweep plan", contract.ErrInvalid)
		}
		if _, protected := surviving[obj.Digest]; protected {
			return fmt.Errorf("%w: object %s is still referenced", contract.ErrConflict, obj.Digest)
		}
	}
	return nil
}

// applyPlan removes the plan's receipts first and its bodies second. It
// aborts on the first filesystem error with no body touched, so any
// shared body still has at least one surviving receipt referencing it.
func (s *Store) applyPlan(plan SweepPlan) (SweepReport, error) {
	if err := s.validatePlan(plan); err != nil {
		return planReport(plan), err
	}
	report := planReport(plan)
	syncedDirs := make(map[string]struct{})
	for _, r := range plan.Receipts {
		state := s.keys[r.Key]
		if state == nil {
			return report, fmt.Errorf("%w: receipt %s generation %d vanished", contract.ErrConflict, r.Key, r.Generation)
		}
		v, ok := state.versions[r.Generation]
		if !ok || v.Digest != r.Digest {
			return report, fmt.Errorf("%w: receipt %s generation %d changed", contract.ErrConflict, r.Key, r.Generation)
		}
		if err := os.Remove(s.receipt(v.Artifact)); err != nil && !contract.IsMissing(err) {
			return report, err
		}
		delete(state.versions, r.Generation)
		dir := s.keyDir(r.Key)
		if _, done := syncedDirs[dir]; !done {
			if err := contract.SyncDir(dir); err != nil {
				return report, err
			}
			syncedDirs[dir] = struct{}{}
		}
	}
	for _, obj := range plan.Objects {
		if err := os.Remove(s.object(obj.Digest)); err != nil && !contract.IsMissing(err) {
			return report, err
		}
	}
	if report.RemovedObjects > 0 {
		if err := contract.SyncDir(s.objects()); err != nil {
			return report, err
		}
	}
	return report, nil
}

// CommitSweep applies a plan only while the cache still matches the
// fingerprint captured at preview time. The fingerprint is recomputed
// under the lock, so any install, lease change or concurrent sweep
// between preview and commit turns into ErrConflict without a single
// file being removed; the caller must take a fresh preview and retry.
func (s *Store) CommitSweep(plan SweepPlan) (SweepReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	objects, err := s.scanObjects()
	if err != nil {
		return SweepReport{}, err
	}
	if s.stateFingerprint(objects) != plan.StateToken {
		report := planReport(plan)
		report.RemovedReceipts, report.RemovedObjects, report.RemovedBytes = 0, 0, 0
		report.Stale = true
		return report, fmt.Errorf("%w: sweep preview is stale, request a new preview", contract.ErrConflict)
	}
	return s.applyPlan(plan)
}

// Sweep keeps the legacy one-shot entry point: build a plan under the
// lock and, unless this is a dry run, apply that same plan while still
// holding it, so the two phases can never observe different state.
func (s *Store) Sweep(now time.Time, o SweepOptions) (SweepReport, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	plan, err := s.buildPlan(now, o)
	if err != nil {
		return SweepReport{}, err
	}
	report := planReport(plan)
	if o.DryRun {
		report.RemovedReceipts, report.RemovedObjects, report.RemovedBytes = 0, 0, 0
		return report, nil
	}
	return s.applyPlan(plan)
}
