package refresh

import (
	"context"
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
	Lease      *disk.Lease
	Age        time.Duration
	Status     string
	Refresh    string
	Revision   uint64
	Prefix     string
	RetryAfter time.Duration
	Err        error
}

func (s Selection) Valid() bool { return s.Lease != nil }

// RetryHint returns an actionable estimate for how long a strict reader that
// could not obtain fresh data should wait before retrying. The key failure
// backoff (the engine's own "wait before another attempt" window) is the
// primary estimate; otherwise the configured retry delay and finally the
// fixed per-source probe pace give a bounded fallback.
func (e *Engine) RetryHint(key string, configured time.Duration) time.Duration {
	now := time.Now()
	e.mu.Lock()
	b, blocked := e.blocked[key]
	e.mu.Unlock()
	if blocked && now.Before(b.Until) {
		if d := b.Until.Sub(now); d > 0 {
			return d
		}
	}
	if configured > 0 {
		return configured
	}
	return probePaceInterval
}

// backoffHint turns an Admission backoff receipt into a remaining wait.
func backoffHint(failure Failure, now time.Time, fallback time.Duration) time.Duration {
	if !failure.Until.IsZero() && now.Before(failure.Until) {
		if d := failure.Until.Sub(now); d > 0 {
			return d
		}
	}
	if fallback > 0 {
		return fallback
	}
	return probePaceInterval
}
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
func (e *Engine) Select(ctx context.Context, key string, q Requirement) Selection {
	revision, c, prefix := e.policies.Resolve(key)
	base := Selection{Revision: revision, Prefix: prefix, Refresh: "none"}
	keepStale := q.Mode == Cached || q.Mode == Available && c.StaleOnError
	current := choose(e.store, key, q, c, base, keepStale)
	if q.Mode == Cached || current.Valid() && current.Status == "fresh" {
		return current
	}
	enqueue := e.Request(key, "read", false)
	base.Refresh = enqueue.State
	if current.Valid() {
		current.Refresh = enqueue.State
		return current
	}
	retry := c.RetryDelay()
	if enqueue.Job == nil {
		base.Err = enqueue.Err
		if enqueue.Failure.Code != "" {
			base.Refresh = enqueue.Failure.Code
			base.RetryAfter = backoffHint(enqueue.Failure, time.Now(), retry)
		} else {
			base.RetryAfter = e.RetryHint(key, retry)
		}
		return base
	}
	wait := durationLimit(c.ReadWait(), q.WaitLimit)
	if wait <= 0 {
		base.Err = unavailable("refresh is in progress")
		base.RetryAfter = e.RetryHint(key, retry)
		return base
	}
	attempt, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	result, err := enqueue.Job.Wait(attempt)
	if err != nil {
		base.Err = fmt.Errorf("%w: foreground wait: %v", contract.ErrUnavailable, err)
		base.Refresh = "waiting"
		base.RetryAfter = e.RetryHint(key, retry)
		return base
	}
	base.Refresh = result.Code
	current = choose(e.store, key, q, c, base, keepStale)
	if current.Valid() {
		return current
	}
	if result.Err != nil {
		current.Err = result.Err
	}
	current.RetryAfter = e.RetryHint(key, retry)
	return current
}
