package refresh

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/mirror"
	"cachequorum/internal/observe"
	"cachequorum/internal/policy"
)

type Result struct {
	Version    contract.Version `json:"version,omitempty"`
	Code       string           `json:"code"`
	RetryUntil time.Time        `json:"-"`
	Err        error            `json:"-"`
}

const (
	CodeOK       = "verified"
	CodeAbsent   = "absent"
	CodeNoQuorum = "no-quorum"
	CodeOlder    = "older"
	CodeFetch    = "fetch-failed"
	CodeCommit   = "store-failed"
	CodePaced    = "paced"
	CodeShutdown = "shutdown"
)

type Job struct {
	Key        string
	revision   uint64
	config     policy.Settings
	enqueued   time.Time
	started    time.Time
	reason     string
	paceBypass bool
	done       chan struct{}
	result     Result
}

func (j *Job) Wait(ctx context.Context) (Result, error) {
	select {
	case <-j.done:
		return j.result, nil
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

type Failure struct {
	Key      string    `json:"key"`
	Code     string    `json:"code"`
	Until    time.Time `json:"until"`
	Revision uint64    `json:"policy_revision"`
	At       time.Time `json:"at"`
	err      error
}
type Status struct {
	Running  int             `json:"running"`
	Pending  int             `json:"pending"`
	Backoffs int             `json:"backoffs"`
	Sources  []mirror.Source `json:"sources"`
	Jobs     []JobView       `json:"jobs"`
}
type JobView struct {
	Key      string     `json:"key"`
	Revision uint64     `json:"policy_revision"`
	Reason   string     `json:"reason"`
	Enqueued time.Time  `json:"enqueued"`
	Started  *time.Time `json:"started,omitempty"`
}
type Engine struct {
	store    *disk.Store
	policies *policy.Manager
	sources  []mirror.Source
	client   *mirror.Client
	events   *observe.Events
	metrics  *observe.Metrics
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	mu       sync.Mutex
	pending  []*Job
	jobs     map[string]*Job
	active   int
	blocked  map[string]Failure
	gate     *probeGate
	stopped  bool
}

func New(store *disk.Store, p *policy.Manager, sources []mirror.Source, events *observe.Events, metrics *observe.Metrics) *Engine {
	ctx, cancel := context.WithCancel(context.Background())
	return &Engine{store: store, policies: p, sources: append([]mirror.Source(nil), sources...), client: mirror.NewClient(),
		events: events, metrics: metrics, ctx: ctx, cancel: cancel, jobs: make(map[string]*Job), blocked: make(map[string]Failure),
		gate: newProbeGate()}
}
func (e *Engine) Status() Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pruneBlocked(time.Now())
	s := Status{Running: e.active, Pending: len(e.pending), Backoffs: len(e.blocked), Sources: append([]mirror.Source(nil), e.sources...),
		Jobs: make([]JobView, 0, len(e.jobs))}
	for _, job := range e.jobs {
		view := JobView{Key: job.Key, Revision: job.revision, Reason: job.reason, Enqueued: job.enqueued.UTC()}
		if !job.started.IsZero() {
			t := job.started.UTC()
			view.Started = &t
		}
		s.Jobs = append(s.Jobs, view)
	}
	sort.Slice(s.Jobs, func(i, j int) bool {
		if !s.Jobs[i].Enqueued.Equal(s.Jobs[j].Enqueued) {
			return s.Jobs[i].Enqueued.Before(s.Jobs[j].Enqueued)
		}
		return s.Jobs[i].Key < s.Jobs[j].Key
	})
	return s
}
func (e *Engine) Backoffs() []Failure {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pruneBlocked(time.Now())
	out := make([]Failure, 0, len(e.blocked))
	for _, item := range e.blocked {
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}
func (e *Engine) Close() {
	e.mu.Lock()
	if !e.stopped {
		e.stopped = true
		e.cancel()
		for _, job := range e.pending {
			job.result = Result{Code: CodeShutdown, Err: contract.ErrUnavailable}
			delete(e.jobs, job.Key)
			close(job.done)
		}
		e.pending = nil
	}
	e.mu.Unlock()
	e.wg.Wait()
	e.client.Close()
}
func classify(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, contract.ErrMissing):
		return "missing"
	case errors.Is(err, contract.ErrConflict):
		return "conflict"
	case errors.Is(err, contract.ErrCorrupt):
		return "corrupt"
	case errors.Is(err, contract.ErrLimit):
		return "limit"
	default:
		return "failed"
	}
}
func unavailable(reason string) error { return fmt.Errorf("%w: %s", contract.ErrUnavailable, reason) }
