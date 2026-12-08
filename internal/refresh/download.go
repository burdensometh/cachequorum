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
	probe, cancel := context.WithTimeout(e.ctx, job.config.ProbeTime())
	votes := e.ballot(probe, job)
	cancel()
	now := time.Now().UTC()
	if dispute := DetectDispute(job.Key, votes, job.revision, now); dispute != nil {
		recorded := e.rememberDispute(dispute)
		e.metrics.Add("dispute", "generation", "detected", 0, 0)
		e.events.Add(observe.Event{Kind: "dispute", Key: job.Key, Outcome: "detected",
			Generation: recorded.Generation, Revision: job.revision, Detail: recorded.describeVariants()})
		return Result{Code: CodeDispute, Err: DisputeError(recorded)}
	}
	group, failure := selectWinner(votes, job.config.Quorum, current)
	if failure.Err != nil {
		return failure
	}
	if dispute := e.disputeForGeneration(job.Key, group.meta.Generation); dispute != nil {
		e.metrics.Add("dispute", "generation", "reaffirmed", 0, 0)
		e.events.Add(observe.Event{Kind: "dispute", Key: job.Key, Outcome: "reaffirmed",
			Generation: dispute.Generation, Revision: job.revision, Detail: dispute.describeVariants()})
		return Result{Code: CodeDispute, Err: DisputeError(dispute)}
	}
	v := contract.Version{Artifact: group.meta, PolicyRevision: job.revision, Sources: make([]string, 0, len(group.voters))}
	for _, vote := range group.voters {
		v.Sources = append(v.Sources, vote.source.Name)
	}
	sort.Strings(v.Sources)
	var staged *disk.Staged
	if !e.store.Present(v.Artifact) {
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
	if e.resolveDispute(job.Key, v.Generation) {
		e.metrics.Add("dispute", "generation", "resolved", 0, 0)
		e.events.Add(observe.Event{Kind: "dispute", Key: job.Key, Outcome: "resolved",
			Generation: v.Generation, Revision: job.revision})
	}
	return Result{Code: CodeOK, Version: v}
}
