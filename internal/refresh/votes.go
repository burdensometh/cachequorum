package refresh

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/mirror"
	"cachequorum/internal/observe"
)

type vote struct {
	source   mirror.Source
	a        contract.Artifact
	err      error
	duration time.Duration
}
type fingerprint struct {
	generation uint64
	size       int64
	digest     string
}
type agreement struct {
	meta   contract.Artifact
	voters []vote
}

func (e *Engine) ballot(ctx context.Context, job *Job) []vote {
	reports := make(chan vote, len(e.sources))
	for _, m := range e.sources {
		go func(s mirror.Source) {
			t := time.Now()
			a, err := e.client.Probe(ctx, s, job.Key)
			reports <- vote{source: s, a: a, err: err, duration: time.Since(t)}
		}(m)
	}
	responses := make([]vote, 0, len(e.sources))
	for range e.sources {
		v := <-reports
		outcome := classify(v.err)
		e.metrics.Add("origin-head", v.source.Name, outcome, v.duration, 0)
		e.events.Add(observe.Event{Kind: "origin-head", Key: job.Key, Source: v.source.Name, Outcome: outcome,
			Generation: v.a.Generation, Revision: job.revision, DurationMS: v.duration.Milliseconds()})
		responses = append(responses, v)
	}
	return responses
}
func coalesce(votes []vote) []agreement {
	groups := make(map[fingerprint]*agreement)
	for _, v := range votes {
		if v.err != nil {
			continue
		}
		id := fingerprint{v.a.Generation, v.a.Size, v.a.Digest}
		g := groups[id]
		if g == nil {
			g = &agreement{meta: v.a}
			groups[id] = g
		}
		if v.a.Published.Before(g.meta.Published) {
			g.meta = v.a
		}
		g.voters = append(g.voters, v)
	}
	result := make([]agreement, 0, len(groups))
	for _, g := range groups {
		result = append(result, *g)
	}
	sort.Slice(result, func(i, j int) bool {
		a, b := result[i], result[j]
		if a.meta.Generation != b.meta.Generation {
			return a.meta.Generation > b.meta.Generation
		}
		if len(a.voters) != len(b.voters) {
			return len(a.voters) > len(b.voters)
		}
		return a.meta.Digest < b.meta.Digest
	})
	return result
}
func selectWinner(votes []vote, quorum int, old contract.Version, localBodyUsable bool) (agreement, Result) {
	groups := coalesce(votes)
	for i, g := range groups {
		if len(g.voters) < quorum {
			continue
		}
		if i+1 < len(groups) && groups[i+1].meta.Generation == g.meta.Generation && len(groups[i+1].voters) >= quorum {
			return agreement{}, Result{Code: CodeNoQuorum, Err: unavailable("incompatible quorums")}
		}
		if old.Generation > g.meta.Generation {
			return agreement{}, Result{Code: CodeOlder, Err: unavailable("source agreement cannot replace current version")}
		}
		if old.Generation == g.meta.Generation && !old.SameVersion(g.meta) {
			return agreement{}, Result{Code: CodeOlder, Err: unavailable("source agreement cannot replace current version")}
		}
		// Same generation with identical metadata is normally a no-op. It is a
		// legitimate restore only while the local body is missing or isolated
		// by a failed verification; otherwise there is nothing to repair.
		if old.Generation == g.meta.Generation && localBodyUsable {
			return agreement{}, Result{Code: CodeOlder, Err: unavailable("current generation already verified")}
		}
		return g, Result{}
	}
	absent := 0
	for _, v := range votes {
		if errors.Is(v.err, contract.ErrMissing) {
			absent++
		}
	}
	if absent == len(votes) {
		return agreement{}, Result{Code: CodeAbsent, Err: contract.ErrMissing}
	}
	return agreement{}, Result{Code: CodeNoQuorum, Err: unavailable(fmt.Sprintf("no artifact reached %d matching sources", quorum))}
}
