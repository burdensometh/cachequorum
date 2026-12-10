package refresh

import (
	"context"
	"errors"
	"io"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/mirror"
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

// stageOrigin fetches one source coordinate and verifies the complete stream
// against the artifact's length and SHA-256, landing the bytes in a private
// staging file. The returned Staged is closed (file handle) but still owns the
// temp path until it is promoted or removed.
func (e *Engine) stageOrigin(ctx context.Context, source mirror.Source, a contract.Artifact) (*disk.Staged, int64, error) {
	body, err := e.client.Fetch(ctx, source, a)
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

// recordOriginAttempt records one upstream transfer attempt in the counters and
// event log using the same vocabulary as the historical per-key download path.
func (e *Engine) recordOriginAttempt(jobKey string, revision uint64, g contract.Artifact, source mirror.Source, start time.Time, n int64, err error) {
	elapsed := time.Since(start)
	outcome := classify(err)
	e.metrics.Add("origin-get", source.Name, outcome, elapsed, n)
	e.events.Add(observe.Event{Kind: "origin-get", Key: jobKey, Source: source.Name, Outcome: outcome, Bytes: n,
		Generation: g.Generation, Revision: revision, DurationMS: elapsed.Milliseconds()})
}
