package refresh

import (
	"context"
	"errors"
	"fmt"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/policy"
)

type ReadMode string

const (
	Available ReadMode = "available"
	Fresh     ReadMode = "fresh"
	Cached    ReadMode = "cached"
)

type Requirement struct {
	Mode          ReadMode
	MinGeneration uint64
	AgeLimit      *time.Duration
	WaitLimit     *time.Duration
}
type Selection struct {
	Lease    *disk.Lease
	Age      time.Duration
	Status   string
	Refresh  string
	Revision uint64
	Prefix   string
	Err      error
	Dispute  *Dispute
}

func (s Selection) Valid() bool { return s.Lease != nil }
func durationLimit(value time.Duration, limit *time.Duration) time.Duration {
	if limit != nil {
		return min(value, *limit)
	}
	return value
}
func choose(store *disk.Store, key string, q Requirement, c policy.Settings, base Selection, canStale bool) Selection {
	lease, err := store.Borrow(key, 0)
	if err != nil {
		base.Err = err
		return base
	}
	age := lease.Version.Age(time.Now())
	fresh := durationLimit(c.Freshness(), q.AgeLimit)
	stale := durationLimit(c.Staleness(), q.AgeLimit)
	if lease.Version.Generation < q.MinGeneration || age > fresh && (!canStale || age > stale) {
		_ = lease.Close()
		base.Err = unavailable("cached version does not meet read requirement")
		return base
	}
	base.Lease = lease
	base.Age = age
	base.Err = nil
	if age <= fresh {
		base.Status = "fresh"
	} else {
		base.Status = "stale"
	}
	return base
}

// applyDispute enforces the quarantine rules on a candidate selection:
// a body belonging to a disputed generation is never served, while an earlier
// verified generation served as a degraded fallback is explicitly marked as
// an old generation under an active dispute.
func (e *Engine) applyDispute(key string, sel *Selection) {
	if sel == nil || sel.Lease == nil {
		return
	}
	generation := sel.Lease.Version.Generation
	if dispute := e.disputeForGeneration(key, generation); dispute != nil {
		_ = sel.Lease.Close()
		sel.Lease = nil
		sel.Status = ""
		sel.Age = 0
		sel.Dispute = dispute
		sel.Refresh = CodeDispute
		sel.Err = DisputeError(dispute)
		return
	}
	if dispute := e.oldGenerationDispute(key, generation); dispute != nil {
		sel.Status = StatusOldGeneration
		sel.Dispute = dispute
	}
}

func (e *Engine) Select(ctx context.Context, key string, q Requirement) Selection {
	revision, c, prefix := e.policies.Resolve(key)
	base := Selection{Revision: revision, Prefix: prefix, Refresh: "none"}
	keepStale := q.Mode == Cached || q.Mode == Available && c.StaleOnError
	current := choose(e.store, key, q, c, base, keepStale)
	e.applyDispute(key, &current)
	if q.Mode == Cached || current.Valid() && current.Status == "fresh" {
		return current
	}
	enqueue := e.Request(key, "read", false)
	base.Refresh = enqueue.State
	if current.Valid() {
		current.Refresh = enqueue.State
		return current
	}
	if enqueue.Job == nil {
		base.Err = enqueue.Err
		if enqueue.Failure.Code != "" {
			base.Refresh = enqueue.Failure.Code
		}
		if errors.Is(base.Err, contract.ErrDisputed) {
			base.Dispute = e.Dispute(key)
		}
		return base
	}
	wait := durationLimit(c.ReadWait(), q.WaitLimit)
	if wait <= 0 {
		base.Err = unavailable("refresh is in progress")
		return base
	}
	attempt, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	result, err := enqueue.Job.Wait(attempt)
	if err != nil {
		base.Err = fmt.Errorf("%w: foreground wait: %v", contract.ErrUnavailable, err)
		base.Refresh = "waiting"
		return base
	}
	base.Refresh = result.Code
	current = choose(e.store, key, q, c, base, keepStale)
	e.applyDispute(key, &current)
	if current.Valid() {
		return current
	}
	if result.Err != nil {
		current.Err = result.Err
	}
	if errors.Is(current.Err, contract.ErrDisputed) {
		current.Dispute = e.Dispute(key)
	}
	return current
}
