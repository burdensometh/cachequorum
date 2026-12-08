package refresh

import (
	"fmt"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/observe"
)

const blockedLimit = 4096

type Admission struct {
	Job     *Job
	State   string
	Failure Failure
	Err     error
}

func (e *Engine) pruneBlocked(now time.Time) {
	for key, b := range e.blocked {
		if !now.Before(b.Until) {
			delete(e.blocked, key)
		}
	}
}
func (e *Engine) saveFailure(job *Job, r Result, now time.Time) {
	if job.config.RetryDelay() == 0 {
		return
	}
	e.saveFailureUntil(job, r, now, now.Add(job.config.RetryDelay()))
}

// saveFailureUntil records a failure whose next attempt is bounded by an
// explicit instant (used by the pace bridge to align the key backoff with the
// per-source 500ms probe window).
func (e *Engine) saveFailureUntil(job *Job, r Result, now, until time.Time) {
	if len(e.blocked) >= blockedLimit {
		e.pruneBlocked(now)
		if len(e.blocked) >= blockedLimit {
			var victim string
			var oldest time.Time
			for key, b := range e.blocked {
				if victim == "" || b.Until.Before(oldest) {
					victim, oldest = key, b.Until
				}
			}
			delete(e.blocked, victim)
		}
	}
	e.blocked[job.Key] = Failure{Key: job.Key, Code: r.Code, Until: until.UTC(),
		Revision: job.revision, At: now.UTC(), err: r.Err}
}
func (e *Engine) Request(key, reason string, force bool) Admission {
	return e.requestAt(key, reason, force, 0)
}

func (e *Engine) requestAt(key, reason string, force bool, expected uint64) Admission {
	if err := contract.Key(key); err != nil {
		return Admission{State: "invalid", Err: err}
	}
	now := time.Now()
	e.mu.Lock()
	defer e.mu.Unlock()
	rev, settings, _ := e.policies.Resolve(key)
	if expected != 0 && expected != rev {
		return Admission{State: "policy-changed", Err: contract.ErrConflict}
	}
	if e.stopped || !settings.Enabled {
		return Admission{State: "paused", Err: unavailable("refresh paused")}
	}
	if job := e.jobs[key]; job != nil {
		e.metrics.Add("admission", reason, "joined", 0, 0)
		return Admission{Job: job, State: "joined"}
	}
	if p, found := e.blocked[key]; found {
		if now.Before(p.Until) && !force && p.Revision == rev {
			e.metrics.Add("admission", reason, "backoff", 0, 0)
			return Admission{State: "backoff", Failure: p, Err: p.err}
		}
		delete(e.blocked, key)
	}
	if e.active >= settings.Workers && len(e.pending) >= settings.Pending {
		e.metrics.Add("admission", reason, "busy", 0, 0)
		return Admission{State: "busy", Err: fmt.Errorf("%w: refresh queue full", contract.ErrLimit)}
	}
	job := &Job{Key: key, revision: rev, config: settings, enqueued: now, reason: reason,
		paceBypass: force, done: make(chan struct{})}
	e.jobs[key] = job
	e.pending = append(e.pending, job)
	e.dispatch(settings.Workers)
	e.metrics.Add("admission", reason, "accepted", 0, 0)
	return Admission{Job: job, State: "accepted"}
}
func (e *Engine) Pulse() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.dispatch(e.policies.Current().Settings.Workers)
}
func (e *Engine) dispatch(workers int) {
	if e.stopped {
		return
	}
	for e.active < workers && len(e.pending) > 0 {
		job := e.pending[0]
		e.pending[0] = nil
		e.pending = e.pending[1:]
		job.started = time.Now()
		e.active++
		e.wg.Add(1)
		go e.work(job)
	}
}
func (e *Engine) work(job *Job) {
	defer e.wg.Done()
	e.events.Add(observe.Event{Kind: "refresh-start", Key: job.Key, Revision: job.revision, Detail: job.reason,
		DurationMS: job.started.Sub(job.enqueued).Milliseconds()})
	r := e.run(job)
	elapsed := time.Since(job.started)
	e.metrics.Add("refresh", job.reason, r.Code, elapsed, 0)
	e.events.Add(observe.Event{Kind: "refresh-end", Key: job.Key, Outcome: r.Code,
		Generation: r.Version.Generation, Revision: job.revision, DurationMS: elapsed.Milliseconds()})
	e.mu.Lock()
	defer e.mu.Unlock()
	job.result = r
	delete(e.jobs, job.Key)
	e.active--
	if r.Err != nil && !e.stopped {
		if r.Code == CodePaced && !r.RetryUntil.IsZero() {
			e.saveFailureUntil(job, r, time.Now(), r.RetryUntil)
		} else {
			e.saveFailure(job, r, time.Now())
		}
	}
	close(job.done)
	e.dispatch(e.policies.Current().Settings.Workers)
}
