package refresh

import (
	"context"
	"errors"
	"sort"
	"time"

	"cachequorum/internal/contract"
)

// run executes one key refresh job.
//
// Every key runs its own ballot against the mirrors and wins its own quorum
// agreement, which is the source ticket for that key's generation. Keys whose
// winning agreement carries byte-identical bodies join one content share: the
// complete body is transferred and verified only once by the share runner,
// while each key then installs its own receipt (its generation, its source
// list and its verification timestamp) against the shared content object.
//
// The shared transfer is owned by the hub rather than by this job, so this
// key's wait budget expiring (or the operator request that started the job
// going away) only detaches this key; other ticket-holding keys still receive
// the shared body. A key that never won a quorum never reaches the hub and can
// never install a receipt from a body another key downloaded.
func (e *Engine) run(job *Job) Result {
	current, _ := e.store.Current(job.Key)
	probe, cancel := context.WithTimeout(e.ctx, job.config.ProbeTime())
	votes := e.ballot(probe, job)
	cancel()
	group, failure := selectWinner(votes, job.config.Quorum, current)
	if failure.Err != nil {
		return failure
	}
	v := contract.Version{Artifact: group.meta, PolicyRevision: job.revision, Sources: make([]string, 0, len(group.voters))}
	for _, vote := range group.voters {
		v.Sources = append(v.Sources, vote.source.Name)
	}
	sort.Strings(v.Sources)

	// The content object may already be in the pool because a concurrent share
	// (or an earlier refresh of any key sharing these bytes) promoted it. The
	// ballot above is still what authorizes THIS key's receipt.
	if e.store.Present(v.Artifact) {
		if e.ctx.Err() != nil {
			return Result{Code: CodeShutdown, Err: e.ctx.Err()}
		}
		v.Verified = time.Now().UTC()
		if err := e.store.Install(v, nil); err != nil {
			return Result{Code: CodeCommit, Err: err}
		}
		return Result{Code: CodeOK, Version: v}
	}

	waiter := e.hub.Join(bodyIdentity(group.meta), job, group)
	waitCtx, cancelWait := context.WithTimeout(e.ctx, job.config.FetchTime())
	outcome := waiter.Wait(waitCtx)
	cancelWait()

	if e.ctx.Err() != nil {
		return Result{Code: CodeShutdown, Err: e.ctx.Err()}
	}
	if outcome.err != nil {
		if errors.Is(outcome.err, context.DeadlineExceeded) {
			return Result{Code: CodeFetch, Err: errors.Join(outcome.err, unavailable("shared body wait exceeded this key's fetch budget"))}
		}
		return Result{Code: outcome.code, Err: outcome.err}
	}

	v.Verified = time.Now().UTC()
	if err := e.store.Install(v, nil); err != nil {
		return Result{Code: CodeCommit, Err: err}
	}
	return Result{Code: CodeOK, Version: v}
}
