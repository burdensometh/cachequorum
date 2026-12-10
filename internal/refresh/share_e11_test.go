package refresh

import (
	"bytes"
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/mirror"
	"cachequorum/internal/observe"
	"cachequorum/internal/policy"
)

// fakeOrigin is a loopback stand-in for one mirror. It serves the same body for
// every key/generation (the test controls the metadata echoed back) and can
// emulate a truncating origin or a slow full transfer.
type e11FakeOrigin struct {
	name    string
	body    []byte
	mode    string // "ok" or "truncate"
	delay   time.Duration
	cut     int64
	missing map[string]bool

	server *httptest.Server

	mu          sync.Mutex
	gets        int
	fullGets    int
	bytesServed int64
	gens        map[string]uint64
}

func e11NewFakeOrigin(t *testing.T, name string, body []byte, mode string) *e11FakeOrigin {
	t.Helper()
	f := &e11FakeOrigin{name: name, body: body, mode: mode, cut: 16, missing: map[string]bool{}, gens: map[string]uint64{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/origin/", f.handle)
	f.server = httptest.NewServer(mux)
	f.server.Config.ErrorLog = log.New(io.Discard, "", 0)
	t.Cleanup(f.server.Close)
	return f
}

func (f *e11FakeOrigin) source() mirror.Source {
	return mirror.Source{Name: f.name, Address: f.server.URL}
}

func (f *e11FakeOrigin) setGeneration(key string, gen uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gens[key] = gen
}

func (f *e11FakeOrigin) counts() (gets, fullGets int, bytesServed int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gets, f.fullGets, f.bytesServed
}

func (f *e11FakeOrigin) handle(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/origin/")
	f.mu.Lock()
	missing := f.missing[key]
	gen := f.gens[key]
	f.mu.Unlock()
	if missing {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if gen == 0 {
		gen = 1
	}
	if q := r.URL.Query().Get("generation"); q != "" {
		if parsed, err := strconv.ParseUint(q, 10, 64); err == nil {
			gen = parsed
		}
	}
	if r.Method == http.MethodGet {
		f.mu.Lock()
		f.gets++
		f.mu.Unlock()
	}
	a := contract.Artifact{Key: key, Generation: gen, Digest: contract.Hash(f.body),
		Size: int64(len(f.body)), Published: time.Now().UTC()}
	h := w.Header()
	contract.WriteArtifact(h, a)
	h.Set(contract.MirrorHeader, f.name)
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Length", strconv.FormatInt(a.Size, 10))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-r.Context().Done():
			return
		}
	}
	w.WriteHeader(http.StatusOK)
	if f.mode == "truncate" {
		n := f.cut
		if n > int64(len(f.body)) {
			n = int64(len(f.body))
		}
		written, _ := w.Write(f.body[:n])
		f.mu.Lock()
		f.bytesServed += int64(written)
		f.mu.Unlock()
		return
	}
	n, err := w.Write(f.body)
	if err == nil {
		f.mu.Lock()
		f.fullGets++
		f.bytesServed += int64(n)
		f.mu.Unlock()
	}
}

func e11NewTestEngine(t *testing.T, origins []*e11FakeOrigin) (*Engine, string) {
	t.Helper()
	root := t.TempDir()
	cacheRoot := filepath.Join(root, "cache")
	store, err := disk.Open(cacheRoot, 128<<20, 64)
	if err != nil {
		t.Fatalf("disk open: %v", err)
	}
	pm, err := policy.Open(filepath.Join(root, "policy.json"), len(origins), time.Now())
	if err != nil {
		t.Fatalf("policy open: %v", err)
	}
	sources := make([]mirror.Source, 0, len(origins))
	for _, o := range origins {
		sources = append(sources, o.source())
	}
	e := New(store, pm, sources, observe.NewEvents(4096), observe.NewMetrics())
	t.Cleanup(e.Close)
	return e, cacheRoot
}

func e11ShareSettings() policy.Settings {
	s := policy.Defaults()
	s.ProbeMS = 3000
	s.FetchMS = 10000
	s.Quorum = 2
	return s
}

func e11TestArtifact(key string, gen uint64, body []byte) contract.Artifact {
	return contract.Artifact{Key: key, Generation: gen, Digest: contract.Hash(body),
		Size: int64(len(body)), Published: time.Now().UTC()}
}

// TestRunCoalescesConcurrentKeys exercises the full job path: two keys with
// identical bytes refresh concurrently; the body is transferred once and each
// key ends with its own receipt and readable lease.
func TestE11RunCoalescesConcurrentKeys(t *testing.T) {
	body := bytes.Repeat([]byte("e11-shared-body-"), 16<<10) // ~224 KiB
	ash := e11NewFakeOrigin(t, "ash", body, "ok")
	birch := e11NewFakeOrigin(t, "birch", body, "ok")
	cedar := e11NewFakeOrigin(t, "cedar", body, "ok")
	for _, o := range []*e11FakeOrigin{ash, birch, cedar} {
		o.delay = 250 * time.Millisecond // widen the overlap window
	}
	ash.setGeneration("alpha", 1)
	birch.setGeneration("alpha", 1)
	cedar.setGeneration("alpha", 1)
	ash.setGeneration("beta", 7)
	birch.setGeneration("beta", 7)
	cedar.setGeneration("beta", 7)

	e, cacheRoot := e11NewTestEngine(t, []*e11FakeOrigin{ash, birch, cedar})
	settings := e11ShareSettings()
	jobA := &Job{Key: "alpha", revision: 1, config: settings, enqueued: time.Now(), done: make(chan struct{})}
	jobB := &Job{Key: "beta", revision: 2, config: settings, enqueued: time.Now(), done: make(chan struct{})}

	var wg sync.WaitGroup
	var ra, rb Result
	wg.Add(2)
	go func() { defer wg.Done(); ra = e.run(jobA) }()
	go func() { defer wg.Done(); rb = e.run(jobB) }()
	wg.Wait()

	if ra.Code != CodeOK {
		t.Fatalf("alpha result %+v", ra)
	}
	if rb.Code != CodeOK {
		t.Fatalf("beta result %+v", rb)
	}
	if ra.Version.Generation != 1 || rb.Version.Generation != 7 {
		t.Fatalf("generations not kept per key: alpha=%d beta=%d", ra.Version.Generation, rb.Version.Generation)
	}
	if ra.Version.Digest != rb.Version.Digest || ra.Version.Digest != contract.Hash(body) {
		t.Fatalf("receipt digests mismatch: %+v %+v", ra.Version, rb.Version)
	}
	if got := ra.Version.Sources; len(got) != 3 || got[0] != "ash" {
		t.Fatalf("alpha sources %v", got)
	}

	totalFull := 0
	for _, o := range []*e11FakeOrigin{ash, birch, cedar} {
		_, full, _ := o.counts()
		totalFull += full
	}
	if totalFull != 1 {
		t.Fatalf("expected exactly one full shared GET across mirrors, got %d", totalFull)
	}

	blobs, err := os.ReadDir(filepath.Join(cacheRoot, "objects"))
	if err != nil {
		t.Fatal(err)
	}
	if len(blobs) != 1 || blobs[0].Name() != contract.Hash(body)+".blob" {
		t.Fatalf("object pool contents: %v", blobs)
	}

	for _, key := range []string{"alpha", "beta"} {
		lease, err := e.store.Borrow(key, 0)
		if err != nil {
			t.Fatalf("borrow %s: %v", key, err)
		}
		got, err := io.ReadAll(lease.Reader(0, lease.Version.Size))
		_ = lease.Close()
		if err != nil || !bytes.Equal(got, body) {
			t.Fatalf("readback %s mismatch: err=%v equal=%v", key, err, bytes.Equal(got, body))
		}
		current, ok := e.store.Current(key)
		if !ok || current.Key != key {
			t.Fatalf("missing current receipt for %s: %+v ok=%v", key, current, ok)
		}
	}

	gets := e.events.Page(0, observe.Filter{Kind: "origin-get"}, 500)
	fullOK := 0
	for _, ev := range gets.Items {
		if ev.Outcome == "ok" && ev.Bytes == int64(len(body)) {
			fullOK++
		}
	}
	if fullOK != 1 {
		t.Fatalf("expected one verified origin-get event, got %d in %+v", fullOK, gets.Items)
	}
	completes := e.events.Page(0, observe.Filter{Kind: "share-complete"}, 500)
	verifiedShares := 0
	for _, ev := range completes.Items {
		if ev.Outcome == "verified" {
			verifiedShares++
		}
	}
	if verifiedShares != 1 {
		t.Fatalf("expected one share-complete verified event, got %d (%+v)", verifiedShares, completes.Items)
	}
}

// TestShareDetachedWaiterAndFailover proves the transfer is owned by the hub:
// the initiating key's wait can be canceled (request gone) while the runner
// fails over from a truncating first candidate to candidates supplied by the
// second key's valid ticket and delivers the body to that key. The detached
// initiator's buffered outcome also succeeds.
func TestE11ShareDetachedWaiterAndFailover(t *testing.T) {
	body := bytes.Repeat([]byte("e11-detach-"), 8<<10) // ~88 KiB
	digest := contract.Hash(body)
	bad := e11NewFakeOrigin(t, "bad", body, "truncate")
	good := e11NewFakeOrigin(t, "good", body, "ok")
	good.delay = 200 * time.Millisecond
	good2 := e11NewFakeOrigin(t, "good2", body, "ok")

	e, _ := e11NewTestEngine(t, []*e11FakeOrigin{bad, good, good2})
	settings := e11ShareSettings()
	id := bodyID{size: int64(len(body)), digest: digest}

	artA := e11TestArtifact("alpha", 1, body)
	groupA := agreement{meta: artA, voters: []vote{
		{source: bad.source(), a: artA, duration: time.Nanosecond},
		{source: good.source(), a: artA, duration: 2 * time.Millisecond},
		{source: good2.source(), a: artA, duration: 3 * time.Millisecond},
	}}
	jobA := &Job{Key: "alpha", revision: 1, config: settings}
	wA := e.hub.Join(id, jobA, groupA)

	// The initiator's wait context is already gone (operator disconnected).
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if out := wA.Wait(canceled); out.err == nil {
		t.Fatal("detached waiter should observe its canceled context")
	}

	artB := e11TestArtifact("beta", 9, body)
	groupB := agreement{meta: artB, voters: []vote{
		{source: bad.source(), a: artB, duration: 100 * time.Millisecond},
		{source: good.source(), a: artB, duration: 10 * time.Millisecond},
		{source: good2.source(), a: artB, duration: 11 * time.Millisecond},
	}}
	jobB := &Job{Key: "beta", revision: 2, config: settings}
	wB := e.hub.Join(id, jobB, groupB)

	ctx, cancelWait := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelWait()
	if out := wB.Wait(ctx); out.err != nil {
		t.Fatalf("peer key should complete via shared failover: code=%s err=%v", out.code, out.err)
	}

	// The detached initiator still receives the successful broadcast on its
	// buffered channel when it collects the result.
	select {
	case out := <-wA.ch:
		if out.err != nil {
			t.Fatalf("detached initiator share outcome failed: %v", out.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("detached initiator did not receive the share outcome")
	}

	if _, fullBad, _ := bad.counts(); fullBad != 0 {
		t.Fatalf("truncating origin must never count a full transfer: %d", fullBad)
	}
	_, fullGood, _ := good.counts()
	_, fullGood2, _ := good2.counts()
	if fullGood+fullGood2 != 1 {
		t.Fatalf("expected one full transfer from healthy origins, got good=%d good2=%d", fullGood, fullGood2)
	}
	if gets, _, _ := bad.counts(); gets == 0 {
		t.Fatal("expected the truncating candidate to be attempted")
	}
	if !e.store.Present(artA) {
		t.Fatal("shared body was not promoted to the content pool")
	}

	// Each key now writes its own independent receipt against the one object.
	vA := contract.Version{Artifact: artA, Verified: time.Now().UTC(), PolicyRevision: 1,
		Sources: []string{"bad", "good", "good2"}}
	vB := contract.Version{Artifact: artB, Verified: time.Now().UTC(), PolicyRevision: 2,
		Sources: []string{"bad", "good", "good2"}}
	if err := e.store.Install(vA, nil); err != nil {
		t.Fatalf("install alpha receipt: %v", err)
	}
	if err := e.store.Install(vB, nil); err != nil {
		t.Fatalf("install beta receipt: %v", err)
	}
	if cur, ok := e.store.Current("alpha"); !ok || cur.Generation != 1 {
		t.Fatalf("alpha receipt wrong: %+v ok=%v", cur, ok)
	}
	if cur, ok := e.store.Current("beta"); !ok || cur.Generation != 9 {
		t.Fatalf("beta receipt wrong: %+v ok=%v", cur, ok)
	}
}

// TestRunTicketlessKeyCannotJoinShare verifies the admission invariant at the
// job boundary: a key without a quorum of matching tickets fails before the
// hub is touched and gets no receipt, even when the shared blob already exists
// in the pool from a legitimate key.
func TestE11RunTicketlessKeyCannotJoinShare(t *testing.T) {
	body := bytes.Repeat([]byte("e11-mooch-"), 4<<10)
	ash := e11NewFakeOrigin(t, "ash", body, "ok")
	birch := e11NewFakeOrigin(t, "birch", body, "ok")
	cedar := e11NewFakeOrigin(t, "cedar", body, "ok")
	birch.missing["moocher"] = true
	cedar.missing["moocher"] = true

	e, _ := e11NewTestEngine(t, []*e11FakeOrigin{ash, birch, cedar})
	settings := e11ShareSettings()

	legit := &Job{Key: "legit", revision: 1, config: settings, done: make(chan struct{})}
	if r := e.run(legit); r.Code != CodeOK {
		t.Fatalf("legit refresh: %+v", r)
	}
	if !e.store.Present(e11TestArtifact("legit", 1, body)) {
		t.Fatal("legit body not in pool")
	}

	moocher := &Job{Key: "moocher", revision: 1, config: settings, done: make(chan struct{})}
	r := e.run(moocher)
	if r.Code != CodeNoQuorum {
		t.Fatalf("ticketless key must get no-quorum, got %+v", r)
	}
	if _, ok := e.store.Current("moocher"); ok {
		t.Fatal("ticketless key must not have a receipt")
	}
}
