package refresh

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/observe"
)

type notifyingReader struct {
	read  io.Reader
	count int64
}

func (r *notifyingReader) Read(buf []byte) (int, error) {
	n, err := r.read.Read(buf)
	r.count += int64(n)
	return n, err
}
func (e *Engine) download(ctx context.Context, job *Job, g agreement) (*disk.Staged, error) {
	sort.Slice(g.voters, func(i, j int) bool {
		a, b := g.voters[i], g.voters[j]
		if a.duration != b.duration {
			return a.duration < b.duration
		}
		return a.source.Name < b.source.Name
	})
	var errs []error
	for _, v := range g.voters {
		if ctx.Err() != nil {
			break
		}
		start := time.Now()
		file, n, err := e.fetch(ctx, g.meta, v)
		elapsed := time.Since(start)
		result := classify(err)
		e.metrics.Add("origin-get", v.source.Name, result, elapsed, n)
		e.events.Add(observe.Event{Kind: "origin-get", Key: job.Key, Source: v.source.Name, Outcome: result, Bytes: n,
			Generation: g.meta.Generation, Revision: job.revision, DurationMS: elapsed.Milliseconds()})
		if err == nil {
			return file, nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", v.source.Name, err))
	}
	return nil, errors.Join(append(errs, ctx.Err(), contract.ErrUnavailable)...)
}
func (e *Engine) fetch(ctx context.Context, a contract.Artifact, v vote) (*disk.Staged, int64, error) {
	body, err := e.client.Fetch(ctx, v.source, a)
	if err != nil {
		return nil, 0, err
	}
	defer body.Close()
	count := &notifyingReader{read: body}
	staged, _, err := e.store.Stage(a, count)
	if err != nil && (errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, contract.ErrCorrupt)) {
		err = errors.Join(contract.ErrCorrupt, err)
	}
	return staged, count.count, err
}
func (e *Engine) run(job *Job) Result {
	current, _ := e.store.Current(job.Key)
	// Establish the true usability of the local body before choosing a winner.
	// Presence (name + size) is not proof of integrity: equal-length corruption
	// keeps the size valid while changing the digest. A failed verification
	// quarantines the object here, so a same-generation mirror agreement can act
	// as an online restore instead of being rejected as an already-current no-op.
	localBodyUsable := false
	if current.Generation != 0 {
		switch err := e.store.VerifyPresent(current.Artifact); {
		case err == nil:
			localBodyUsable = true
		case errors.Is(err, contract.ErrMissing) || errors.Is(err, contract.ErrCorrupt):
			localBodyUsable = false
		default:
			return Result{Code: CodeCommit, Err: err}
		}
	}
	probe, cancel := context.WithTimeout(e.ctx, job.config.ProbeTime())
	votes := e.ballot(probe, job)
	cancel()
	group, failure := selectWinner(votes, job.config.Quorum, current, localBodyUsable)
	if failure.Err != nil {
		return failure
	}
	v := contract.Version{Artifact: group.meta, PolicyRevision: job.revision, Sources: make([]string, 0, len(group.voters))}
	for _, vote := range group.voters {
		v.Sources = append(v.Sources, vote.source.Name)
	}
	sort.Strings(v.Sources)
	var staged *disk.Staged
	// Re-hash the target object unless it is byte-identical to the current body
	// that was just verified above (same digest means the same content object).
	// Presence (name + size) is never trusted on its own: a missing or isolated
	// object forces a fresh download, which verifies every byte before install.
	alreadyVerified := current.Generation != 0 && current.SameBytes(v.Artifact) && localBodyUsable
	verifyErr := error(nil)
	if !alreadyVerified {
		verifyErr = e.store.VerifyPresent(v.Artifact)
	}
	if verifyErr != nil && !errors.Is(verifyErr, contract.ErrMissing) && !errors.Is(verifyErr, contract.ErrCorrupt) {
		return Result{Code: CodeCommit, Err: verifyErr}
	}
	if verifyErr != nil {
		fetch, cancel := context.WithTimeout(e.ctx, job.config.FetchTime())
		var err error
		staged, err = e.download(fetch, job, group)
		cancel()
		if err != nil {
			return Result{Code: CodeFetch, Err: err}
		}
		defer staged.Close()
	}
	if e.ctx.Err() != nil {
		return Result{Code: CodeShutdown, Err: e.ctx.Err()}
	}
	v.Verified = time.Now().UTC()
	if err := e.store.Install(v, staged); err != nil {
		return Result{Code: CodeCommit, Err: err}
	}
	return Result{Code: CodeOK, Version: v}
}
