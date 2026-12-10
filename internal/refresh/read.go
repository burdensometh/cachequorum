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
	Lease        *disk.Lease
	Age          time.Duration
	Status       string
	Refresh      string
	Revision     uint64
	Prefix       string
	LocalCorrupt bool
	Err          error
}

func (s Selection) Valid() bool { return s.Lease != nil }
func durationLimit(value time.Duration, limit *time.Duration) time.Duration {
	if limit != nil {
		return min(value, *limit)
	}
	return value
}

// localCorruption reports whether the failure to borrow is a confirmed local
// integrity problem (isolated body or a size mismatch Borrow just quarantined),
// as opposed to a plain miss. Such a body can never satisfy a read, even a
// conditional one, and must trigger recovery rather than be served.
func localCorruption(err error) bool {
	return errors.Is(err, contract.ErrCorrupt)
}

func choose(store *disk.Store, key string, q Requirement, c policy.Settings, base Selection, canStale bool) Selection {
	lease, err := store.Borrow(key, 0)
	if err != nil {
		base.Err = err
		base.LocalCorrupt = localCorruption(err)
		if base.LocalCorrupt {
			// No verified local copy exists for this key until a refresh restores
			// one; never fall back to stale serving of the isolated body.
			base.Status = ""
		}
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
func (e *Engine) Select(ctx context.Context, key string, q Requirement) Selection {
	revision, c, prefix := e.policies.Resolve(key)
	base := Selection{Revision: revision, Prefix: prefix, Refresh: "none"}
	keepStale := q.Mode == Cached || q.Mode == Available && c.StaleOnError
	current := choose(e.store, key, q, c, base, keepStale)
	// A confirmed corrupt local body is never a valid selection regardless of
	// read mode: the request must fail until a verified body is restored.
	if current.LocalCorrupt {
		current.Lease = nil
		current.Status = ""
	}
	if q.Mode == Cached {
		// Cached mode never contacts mirrors. A corrupt isolated body therefore
		// surfaces as strict unavailability rather than a silent bad read.
		return current
	}
	if current.Valid() && current.Status == "fresh" {
		return current
	}
	enqueue := e.Request(key, "read", current.LocalCorrupt)
	base.Refresh = enqueue.State
	if current.Valid() {
		current.Refresh = enqueue.State
		return current
	}
	if enqueue.Job == nil {
		base.Err = enqueue.Err
		base.LocalCorrupt = current.LocalCorrupt
		if enqueue.Failure.Code != "" {
			base.Refresh = enqueue.Failure.Code
		}
		return base
	}
	wait := durationLimit(c.ReadWait(), q.WaitLimit)
	if wait <= 0 {
		base.Err = unavailable("refresh is in progress")
		base.LocalCorrupt = current.LocalCorrupt
		return base
	}
	attempt, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	result, err := enqueue.Job.Wait(attempt)
	if err != nil {
		base.Err = fmt.Errorf("%w: foreground wait: %v", contract.ErrUnavailable, err)
		base.Refresh = "waiting"
		base.LocalCorrupt = current.LocalCorrupt
		return base
	}
	base.Refresh = result.Code
	current = choose(e.store, key, q, c, base, keepStale)
	if current.LocalCorrupt {
		current.Lease = nil
		current.Status = ""
	}
	if current.Valid() {
		return current
	}
	if result.Err != nil {
		current.Err = result.Err
	}
	return current
}
