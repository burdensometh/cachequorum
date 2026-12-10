package refresh

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/mirror"
	"cachequorum/internal/observe"
	"cachequorum/internal/policy"
)

// shareDrainGrace bounds how long a transfer runner waits for candidate sources
// contributed by keys whose ballots finish just after the share drained its
// current ticket set. All participants run on loopback, so concurrent
// refreshes register within milliseconds; the grace only covers scheduling
// skew and keeps the failure path bounded.
const shareDrainGrace = 150 * time.Millisecond

// bodyID is the shareable identity of a complete body: its verified length and
// SHA-256. Key and generation are deliberately not part of it: one batch
// publication can place byte-identical content under many keys, each with its
// own generation and its own source tickets.
type bodyID struct {
	size   int64
	digest string
}

func bodyIdentity(a contract.Artifact) bodyID {
	return bodyID{size: a.Size, digest: a.Digest}
}

// shareCandidate is one source coordinate that can supply the shared bytes.
// The HTTP coordinate is key/generation specific (mirror origins are scoped
// by key), while the verifiable payload is identified by bodyID.
type shareCandidate struct {
	seq      uint64
	source   mirror.Source
	meta     contract.Artifact
	ownerKey string
	revision uint64
	rank     time.Duration
	fetchMS  int
}

func candidateLess(a, b shareCandidate) bool {
	if a.rank != b.rank {
		return a.rank < b.rank
	}
	if a.source.Name != b.source.Name {
		return a.source.Name < b.source.Name
	}
	if a.ownerKey != b.ownerKey {
		return a.ownerKey < b.ownerKey
	}
	if a.meta.Generation != b.meta.Generation {
		return a.meta.Generation < b.meta.Generation
	}
	return a.seq < b.seq
}

// shareOutcome is delivered to every key waiting on a share. A nil error means
// the verified body is now in the content pool and the key may install its own
// receipt. code is the refresh Result code to use when the transfer failed.
type shareOutcome struct {
	code string
	err  error
}

type shareWaiter struct {
	key string
	ch  chan shareOutcome
}

// ShareView is the observability snapshot of one in-flight shared transfer.
type ShareView struct {
	Digest     string    `json:"digest"`
	Size       int64     `json:"size"`
	Candidates int       `json:"candidates"`
	Waiters    int       `json:"waiters"`
	Attempts   int       `json:"attempts"`
	StartedAt  time.Time `json:"started_at"`
}

// shareHub owns the active content shares for an Engine. There is at most one
// live share per bodyID; every key that joins has already won its own quorum
// ballot, which is the only admission ticket the hub accepts.
type shareHub struct {
	e       *Engine
	mu      sync.Mutex
	active  map[bodyID]*share
	nextSeq atomic.Uint64
}

func newShareHub(e *Engine) *shareHub {
	return &shareHub{e: e, active: make(map[bodyID]*share)}
}

func (h *shareHub) snapshot() []ShareView {
	h.mu.Lock()
	shares := make([]*share, 0, len(h.active))
	for _, sh := range h.active {
		shares = append(shares, sh)
	}
	h.mu.Unlock()
	views := make([]ShareView, 0, len(shares))
	for _, sh := range shares {
		views = append(views, sh.view())
	}
	sort.Slice(views, func(i, j int) bool { return views[i].Digest < views[j].Digest })
	return views
}

func (h *shareHub) remove(sh *share) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if current := h.active[sh.id]; current == sh {
		delete(h.active, sh.id)
	}
}

// Join registers a key holding a winning agreement (its independent source
// tickets) for id and returns the waiter that will receive the shared outcome.
// It never performs an upstream transfer itself; the first join starts the
// detached runner so the transfer survives any one waiter's timeout or the
// disappearance of the initiating request.
func (h *shareHub) Join(id bodyID, job *Job, group agreement) *shareWaiter {
	cands := make([]shareCandidate, 0, len(group.voters))
	for _, v := range group.voters {
		fetchMS := job.config.FetchMS
		if fetchMS <= 0 {
			fetchMS = policy.Defaults().FetchMS
		}
		cands = append(cands, shareCandidate{
			seq: h.nextSeq.Add(1), source: v.source, meta: v.a, ownerKey: job.Key,
			revision: job.revision, rank: v.duration, fetchMS: fetchMS,
		})
	}

	h.mu.Lock()
	sh := h.active[id]
	created := false
	if sh == nil {
		sh = &share{id: id, hub: h, kick: make(chan struct{}, 1), done: make(chan struct{}),
			started: time.Now().UTC(), tried: make(map[uint64]bool)}
		h.active[id] = sh
		created = true
	}
	h.mu.Unlock()

	if !created {
		sh.addCandidates(cands)
		sh.kickSignal()
	} else {
		sh.addCandidates(cands)
		h.e.wg.Add(1)
		go sh.run()
	}

	w := &shareWaiter{key: job.Key, ch: make(chan shareOutcome, 1)}
	sh.addWaiter(w)

	h.e.events.Add(observe.Event{Kind: "share-join", Key: job.Key, Outcome: "joined",
		Generation: group.meta.Generation, Revision: job.revision, Bytes: id.size, Detail: id.digest})
	h.e.metrics.Add("share", "join", "joined", 0, 0)
	return w
}

// Wait blocks until the share reaches a terminal outcome or ctx expires.
// A context expiry only detaches this key's wait; it never cancels the shared
// transfer or affects other waiters.
func (w *shareWaiter) Wait(ctx context.Context) shareOutcome {
	select {
	case out := <-w.ch:
		return out
	case <-ctx.Done():
		return shareOutcome{code: CodeFetch, err: errors.Join(ctx.Err(), contract.ErrUnavailable)}
	}
}

// share is one coordinated transfer of a single body. Its runner is owned by
// the hub, not by any joining Job, and its candidate set is the union of the
// valid tickets contributed by all participant keys.
type share struct {
	id      bodyID
	hub     *shareHub
	kick    chan struct{}
	done    chan struct{}
	started time.Time

	mu        sync.Mutex
	cands     []shareCandidate
	tried     map[uint64]bool
	waiters   []*shareWaiter
	finished  bool
	outcome   shareOutcome
	attempts  int
	lastBytes int64
}

func (sh *share) view() ShareView {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return ShareView{Digest: sh.id.digest, Size: sh.id.size, Candidates: len(sh.cands),
		Waiters: len(sh.waiters), Attempts: sh.attempts, StartedAt: sh.started}
}

func (sh *share) addCandidates(cands []shareCandidate) {
	sh.mu.Lock()
	sh.cands = append(sh.cands, cands...)
	sh.mu.Unlock()
}

func (sh *share) addWaiter(w *shareWaiter) {
	sh.mu.Lock()
	if sh.finished {
		out := sh.outcome
		sh.mu.Unlock()
		w.ch <- out
		return
	}
	sh.waiters = append(sh.waiters, w)
	sh.mu.Unlock()
}

func (sh *share) kickSignal() {
	select {
	case sh.kick <- struct{}{}:
	default:
	}
}

// takeNext returns the highest-priority candidate that has not been attempted.
func (sh *share) takeNext() (shareCandidate, bool) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.finished {
		return shareCandidate{}, false
	}
	best := -1
	for i := range sh.cands {
		c := sh.cands[i]
		if sh.tried[c.seq] {
			continue
		}
		if best == -1 || candidateLess(c, sh.cands[best]) {
			best = i
		}
	}
	if best == -1 {
		return shareCandidate{}, false
	}
	c := sh.cands[best]
	sh.tried[c.seq] = true
	sh.attempts++
	return c, true
}

// finish terminates the share exactly once and delivers the outcome to every
// waiter. The share is then removed from the hub so a later key starts a fresh
// attempt if the transfer failed.
func (sh *share) finish(out shareOutcome) {
	sh.mu.Lock()
	if sh.finished {
		sh.mu.Unlock()
		return
	}
	sh.finished = true
	sh.outcome = out
	waiters := append([]*shareWaiter(nil), sh.waiters...)
	sh.waiters = nil
	close(sh.done)
	sh.mu.Unlock()

	for _, w := range waiters {
		w.ch <- out
	}
	sh.hub.remove(sh)

	elapsed := time.Since(sh.started)
	outcome := "verified"
	detail := fmt.Sprintf("digest=%s", sh.id.digest)
	if out.err != nil {
		outcome = classify(out.err)
		detail = fmt.Sprintf("digest=%s err=%v", sh.id.digest, out.err)
	}
	sh.hub.e.metrics.Add("share", "transfer", outcome, elapsed, sh.lastBytes)
	sh.hub.e.events.Add(observe.Event{Kind: "share-complete", Outcome: outcome, Bytes: sh.lastBytes,
		DurationMS: elapsed.Milliseconds(), Detail: detail})
}

// run is the detached transfer state machine. It tries candidates from every
// participant ticket in priority order and fails over on any upstream or
// verification error. A verified body is promoted once into the content pool
// and every ticket-holding key is released to install its own receipt.
func (sh *share) run() {
	defer sh.hub.e.wg.Done()
	e := sh.hub.e

	var attemptErrs []error
	for {
		cand, ok := sh.takeNext()
		if ok {
			sh.attempt(cand, &attemptErrs)
			if sh.isFinished() {
				return
			}
			continue
		}

		// Every candidate known so far has been attempted. Wait briefly for
		// candidates from a concurrently joining key, for engine shutdown, or
		// for the bounded registration grace.
		timer := time.NewTimer(shareDrainGrace)
		select {
		case <-sh.kick:
			timer.Stop()
			continue
		case <-e.ctx.Done():
			timer.Stop()
			sh.finish(shareOutcome{code: CodeShutdown, err: e.ctx.Err()})
			return
		case <-timer.C:
			sh.finish(shareOutcome{code: CodeFetch,
				err: errors.Join(append(attemptErrs, contract.ErrUnavailable)...)})
			return
		}
	}
}

func (sh *share) isFinished() bool {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.finished
}

// attempt executes one candidate transfer. On success the verified staging
// body is promoted to the shared object pool and the share completes; on any
// error the attempt is recorded and the runner moves to the next candidate.
func (sh *share) attempt(cand shareCandidate, attemptErrs *[]error) {
	e := sh.hub.e
	start := time.Now()
	ctx, cancel := context.WithTimeout(e.ctx, time.Duration(cand.fetchMS)*time.Millisecond)
	defer cancel()

	staged, n, err := e.stageOrigin(ctx, cand.source, cand.meta)
	e.recordOriginAttempt(cand.ownerKey, cand.revision, cand.meta, cand.source, start, n, err)
	if err != nil {
		*attemptErrs = append(*attemptErrs, fmt.Errorf("%s: %w", cand.source.Name, err))
		return
	}

	if err := e.store.PromoteObject(staged); err != nil {
		_ = staged.Close()
		sh.finish(shareOutcome{code: CodeCommit, err: err})
		return
	}
	_ = staged.Close()

	sh.mu.Lock()
	sh.lastBytes = n
	sh.mu.Unlock()
	sh.finish(shareOutcome{})
}
