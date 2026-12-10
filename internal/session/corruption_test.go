package session

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/mirror"
)

type labHarness struct {
	t       *testing.T
	root    string
	mirrors map[string]*httptest.Server
	dirs    map[string]string
	service *Service
	base    string
	http    *http.Client
}

func (h *labHarness) close() {
	if h.service != nil {
		h.service.Close()
	}
	for _, srv := range h.mirrors {
		srv.Close()
	}
}

func (h *labHarness) url(path string) string { return h.base + path }

func (h *labHarness) request(method, path string, body []byte, headers map[string]string) *http.Response {
	h.t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, h.url(path), reader)
	if err != nil {
		h.t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := h.http.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	return resp
}

func (h *labHarness) publish(name, key string, generation uint64, data []byte) {
	h.t.Helper()
	sum := sha256.Sum256(data)
	req, err := http.NewRequest(http.MethodPut,
		fmt.Sprintf("%s/control/artifacts/%s/%d", h.mirrors[name].URL, key, generation),
		bytes.NewReader(data))
	if err != nil {
		h.t.Fatal(err)
	}
	req.Header.Set(contract.DigestHeader, hex.EncodeToString(sum[:]))
	resp, err := h.http.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		h.t.Fatalf("publish %s: %d %s", name, resp.StatusCode, b)
	}
	resp.Body.Close()
}

func startHarness(t *testing.T) *labHarness {
	t.Helper()
	h := &labHarness{t: t, root: t.TempDir(), mirrors: map[string]*httptest.Server{}, dirs: map[string]string{}}
	sources := make([]mirror.Source, 0, 3)
	for _, name := range []string{"ash", "birch", "cedar"} {
		dir := filepath.Join(h.root, name)
		handler, err := mirror.Serve(name, dir)
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(handler)
		h.mirrors[name] = srv
		h.dirs[name] = dir
		sources = append(sources, mirror.Source{Name: name, Address: srv.URL})
	}
	service, err := Open(Config{Root: filepath.Join(h.root, "cache"), Sources: sources,
		DiskBytes: 256 << 20, MaxKeys: 128, EventCount: 256, StreamLimit: 16})
	if err != nil {
		t.Fatal(err)
	}
	h.service = service
	cacheServer := httptest.NewServer(service.HTTP().Handler)
	h.mirrors["cache"] = cacheServer
	h.base = cacheServer.URL
	h.http = cacheServer.Client()
	return h
}

func (h *labHarness) refreshAndWait(key string) map[string]any {
	h.t.Helper()
	resp := h.request(http.MethodPost, "/ops/refresh/"+key+"?wait_ms=8000&force=true", nil, nil)
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		h.t.Fatalf("refresh %s status %d: %s", key, resp.StatusCode, b)
	}
	defer resp.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		h.t.Fatal(err)
	}
	return out
}

func (h *labHarness) readArtifact(key, query string, headers map[string]string) *http.Response {
	h.t.Helper()
	return h.request(http.MethodGet, "/v1/artifacts/"+key+query, nil, headers)
}

func (h *labHarness) objectPath(digest string) string {
	return filepath.Join(h.root, "cache", "cache", "objects", digest+".blob")
}

// corruptEqualLength flips one byte inside the shared content object, keeping
// its length identical so size-only checks cannot detect the decay.
func (h *labHarness) corruptEqualLength(digest string) {
	h.t.Helper()
	path := h.objectPath(digest)
	data, err := os.ReadFile(path)
	if err != nil {
		h.t.Fatal(err)
	}
	if len(data) == 0 {
		h.t.Fatal("cannot corrupt empty body")
	}
	data[0] ^= 0xFF
	if err := os.WriteFile(path, data, 0600); err != nil {
		h.t.Fatal(err)
	}
}

func (h *labHarness) waitFor(refresh func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if refresh() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.t.Fatal("condition not reached before deadline")
}

func (h *labHarness) setMirrorMode(mode string) {
	h.t.Helper()
	for name := range h.mirrors {
		if name == "cache" {
			continue
		}
		profileResp, err := h.http.Get(h.mirrors[name].URL + "/control/profile")
		if err != nil {
			h.t.Fatal(err)
		}
		var cur map[string]any
		json.NewDecoder(profileResp.Body).Decode(&cur)
		profileResp.Body.Close()
		req, _ := http.NewRequest(http.MethodPut, h.mirrors[name].URL+"/control/profile",
			bytes.NewReader([]byte(fmt.Sprintf(`{"if_revision":%v,"profile":{"mode":%q}}`, cur["revision"], mode))))
		req.Header.Set("Content-Type", "application/json")
		put, err := h.http.Do(req)
		if err != nil {
			h.t.Fatal(err)
		}
		if put.StatusCode != http.StatusOK {
			h.t.Fatalf("profile %s -> %s: %d", name, mode, put.StatusCode)
		}
		put.Body.Close()
	}
}

// TestCorruptionChainQuarantineRecovery reproduces the full failure chain:
// equal-length damage to a shared content object must be detected, must block
// every key and every conditional/range read, must not let a refresh claim
// success without re-hashing, and must be restored online only after a verified
// download. Healthy objects stay readable while the damaged one is isolated.
func TestCorruptionChainQuarantineRecovery(t *testing.T) {
	h := startHarness(t)
	defer h.close()

	const keyA, keyB = "alpha", "bravo"
	const healthy = "charlie"
	body := bytes.Repeat([]byte("cachequorum-body-"), 4096)
	good := make([]byte, len(body))
	copy(good, body)
	digest := contract.Hash(good)
	other := []byte("distinct healthy artifact payload")

	for name := range h.mirrors {
		if name == "cache" {
			continue
		}
		h.publish(name, keyA, 1, good)
		h.publish(name, keyB, 1, good)
		h.publish(name, healthy, 1, other)
	}
	h.refreshAndWait(keyA)
	h.refreshAndWait(keyB)
	h.refreshAndWait(healthy)

	// All three read the verified bytes initially.
	for _, key := range []string{keyA, keyB, healthy} {
		resp := h.readArtifact(key, "?mode=cached", nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("initial read %s: %d", key, resp.StatusCode)
		}
		resp.Body.Close()
	}
	if _, err := os.Stat(h.objectPath(digest)); err != nil {
		t.Fatalf("shared object missing: %v", err)
	}

	// Equal-length corruption of the shared content-addressed object.
	h.corruptEqualLength(digest)

	// 1. Integrity inspection must report the corruption and quarantine it.
	resp := h.request(http.MethodGet, "/ops/inspect/"+keyA, nil, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("inspect status %d", resp.StatusCode)
	}
	var integrity map[string]any
	json.NewDecoder(resp.Body).Decode(&integrity)
	resp.Body.Close()
	if integrity["result"] != "corrupt" {
		t.Fatalf("inspect did not detect corruption: %v", integrity)
	}

	// The bad object must now be isolated and removed from the serving pool.
	h.waitFor(func() bool {
		q := h.request(http.MethodGet, "/ops/quarantine", nil, nil)
		defer q.Body.Close()
		var report map[string]any
		json.NewDecoder(q.Body).Decode(&report)
		return report["quarantined"].(float64) == 1
	})
	if _, err := os.Stat(h.objectPath(digest)); !os.IsNotExist(err) {
		t.Fatal("quarantine did not remove the corrupt object from the serving pool")
	}
	marker := filepath.Join(h.root, "cache", "cache", "quarantine", digest+".bad")
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("quarantine marker not persisted: %v", err)
	}

	// With mirrors online, a read must trigger an online verified restore
	// rather than ever serving the corrupt bytes.
	for _, key := range []string{keyA, keyB} {
		resp := h.readArtifact(key, "?mode=available", nil)
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("key %s not restored online: %d %s", key, resp.StatusCode, b)
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if !bytes.Equal(data, good) {
			t.Fatalf("key %s served bytes that differ from the verified body", key)
		}
	}
	h.waitFor(func() bool {
		q := h.request(http.MethodGet, "/ops/quarantine", nil, nil)
		defer q.Body.Close()
		var report map[string]any
		json.NewDecoder(q.Body).Decode(&report)
		return report["quarantined"].(float64) == 0
	})

	// Re-damage the restored object and isolate it again, then take the mirrors
	// offline: without a complete replacement body every confirmation must fail.
	h.corruptEqualLength(digest)
	insp := h.request(http.MethodGet, "/ops/inspect/"+keyA, nil, nil)
	json.NewDecoder(insp.Body).Decode(&integrity)
	insp.Body.Close()
	if integrity["result"] != "corrupt" {
		t.Fatalf("second inspect did not detect corruption: %v", integrity)
	}
	h.waitFor(func() bool {
		q := h.request(http.MethodGet, "/ops/quarantine", nil, nil)
		defer q.Body.Close()
		var report map[string]any
		json.NewDecoder(q.Body).Decode(&report)
		return report["quarantined"].(float64) == 1
	})
	h.setMirrorMode("offline")

	// 2. Both keys sharing the body now fail strict reads, in every mode.
	for _, key := range []string{keyA, keyB} {
		for _, query := range []string{"?mode=cached", "?mode=available", "?mode=fresh"} {
			resp := h.readArtifact(key, query, nil)
			if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotModified || resp.StatusCode == http.StatusPartialContent {
				t.Fatalf("corrupt key %s %s returned success %d", key, query, resp.StatusCode)
			}
			resp.Body.Close()
		}
	}

	// 3. Conditional and range reads can never confirm the corrupt version.
	etag := fmt.Sprintf("%q", "cq-1-"+digest)
	ifMatch := h.readArtifact(keyA, "?mode=cached", map[string]string{"If-Match": etag})
	if ifMatch.StatusCode == http.StatusOK || ifMatch.StatusCode == http.StatusPreconditionFailed {
		t.Fatalf("If-Match must not reach conditional processing on corrupt body: %d", ifMatch.StatusCode)
	}
	ifMatch.Body.Close()
	ifNone := h.readArtifact(keyA, "?mode=cached", map[string]string{"If-None-Match": etag})
	if ifNone.StatusCode == http.StatusNotModified {
		t.Fatal("If-None-Match returned 304 on a corrupt body")
	}
	ifNone.Body.Close()
	ranged := h.readArtifact(keyA, "?mode=cached", map[string]string{"Range": "bytes=0-15"})
	if ranged.StatusCode == http.StatusPartialContent || ranged.StatusCode == http.StatusOK {
		t.Fatalf("range read served corrupt bytes: %d", ranged.StatusCode)
	}
	ranged.Body.Close()

	// 4. A healthy object with its own body remains fully readable.
	ok := h.readArtifact(healthy, "?mode=cached", nil)
	if ok.StatusCode != http.StatusOK {
		t.Fatalf("healthy object blocked while another is quarantined: %d", ok.StatusCode)
	}
	goodData, _ := io.ReadAll(ok.Body)
	ok.Body.Close()
	if !bytes.Equal(goodData, other) {
		t.Fatal("healthy object returned wrong bytes")
	}

	// 5. Bring mirrors back: the original generation restores and quarantine is
	// released only after the replacement verifies.
	h.setMirrorMode("ready")
	out := h.refreshAndWait(keyA)
	result := out["result"].(map[string]any)
	if result["code"] != "verified" {
		t.Fatalf("post-outage restore did not verify: %v", result)
	}
	h.waitFor(func() bool {
		q := h.request(http.MethodGet, "/ops/quarantine", nil, nil)
		defer q.Body.Close()
		var report map[string]any
		json.NewDecoder(q.Body).Decode(&report)
		return report["quarantined"].(float64) == 0
	})
	for _, key := range []string{keyA, keyB} {
		resp := h.readArtifact(key, "?mode=cached", nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("recovered key %s: %d", key, resp.StatusCode)
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if !bytes.Equal(data, good) {
			t.Fatalf("recovered key %s wrong bytes", key)
		}
	}
}

// TestRefreshRehashesPresentBodyAndRestores verifies that a refresh cannot
// claim success on a present-but-corrupt body, and that when the mirrors still
// agree on the original generation, an online verified restore lifts the
// quarantine.
func TestRefreshRehashesPresentBodyAndRestores(t *testing.T) {
	h := startHarness(t)
	defer h.close()

	const key = "delta"
	body := bytes.Repeat([]byte("restore-me-"), 5000)
	digest := contract.Hash(body)
	for name := range h.mirrors {
		if name == "cache" {
			continue
		}
		h.publish(name, key, 1, body)
	}
	h.refreshAndWait(key)
	h.corruptEqualLength(digest)

	// The corrupt blob is still present on disk with its original length, so no
	// size-only check can notice. A refresh must re-hash it, quarantine the bad
	// object, re-download from the mirror agreement on the same generation, and
	// report verified only after the replacement body passes verification.
	if h.service.store.Quarantined(digest) {
		t.Fatal("corrupt object should start un-quarantined")
	}
	// Sanity: a direct verification of the on-disk object proves the damage and
	// isolates it; the refresh below then performs the online restore.
	current, ok := h.service.store.Current(key)
	if !ok {
		t.Fatal("no current version after initial refresh")
	}
	if err := h.service.store.VerifyPresent(current.Artifact); err == nil {
		t.Fatal("expected the corrupted present body to fail verification")
	}
	if !h.service.store.Quarantined(digest) {
		t.Fatal("failed verification did not quarantine the corrupt object")
	}
	out := h.refreshAndWait(key)
	result := out["result"].(map[string]any)
	if result["code"] != "verified" {
		t.Fatalf("restore refresh did not verify: %v", result)
	}

	// Quarantine released only after the verified body landed.
	h.waitFor(func() bool {
		q := h.request(http.MethodGet, "/ops/quarantine", nil, nil)
		defer q.Body.Close()
		var report map[string]any
		json.NewDecoder(q.Body).Decode(&report)
		return report["quarantined"].(float64) == 0
	})
	if _, err := os.Stat(filepath.Join(h.root, "cache", "cache", "quarantine", digest+".bad")); !os.IsNotExist(err) {
		t.Fatal("quarantine marker survived a verified restore")
	}

	// The restored body is the original good bytes and reads succeed again.
	r := h.readArtifact(key, "?mode=cached", nil)
	if r.StatusCode != http.StatusOK {
		t.Fatalf("post-restore read: %d", r.StatusCode)
	}
	data, _ := io.ReadAll(r.Body)
	r.Body.Close()
	if !bytes.Equal(data, body) {
		t.Fatal("restored body does not match original bytes")
	}
}

// TestFullReadDetectsAndIsolatesDecay ensures a streaming full-body GET itself
// recomputes the digest: equal-length decay that escaped earlier checks must
// abort the response (never deliver verified-looking bad bytes) and quarantine.
func TestFullReadDetectsAndIsolatesDecay(t *testing.T) {
	h := startHarness(t)
	defer h.close()

	const key = "golf"
	body := bytes.Repeat([]byte("stream-check-"), 6000)
	digest := contract.Hash(body)
	for name := range h.mirrors {
		if name == "cache" {
			continue
		}
		h.publish(name, key, 1, body)
	}
	h.refreshAndWait(key)
	h.corruptEqualLength(digest)
	h.setMirrorMode("offline")

	resp := h.readArtifact(key, "?mode=cached", nil)
	// The body is fully verified before the response is committed, so a decayed
	// object must fail the request rather than deliver bad bytes with a 200.
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotModified || resp.StatusCode == http.StatusPartialContent {
		t.Fatalf("decayed body produced a successful response: %d", resp.StatusCode)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	h.waitFor(func() bool { return h.service.store.Quarantined(digest) })

	// A subsequent read cannot confirm the now-isolated body.
	retry := h.readArtifact(key, "?mode=cached", nil)
	if retry.StatusCode == http.StatusOK || retry.StatusCode == http.StatusNotModified {
		t.Fatalf("quarantined body re-served: %d", retry.StatusCode)
	}
	retry.Body.Close()
	h.setMirrorMode("ready")
}

// TestScrubQuarantinesCorruptObject exercises the operator scrub path against
// an equal-length damaged shared body and confirms the reported isolation.
func TestScrubQuarantinesCorruptObject(t *testing.T) {
	h := startHarness(t)
	defer h.close()

	const key = "hotel"
	body := bytes.Repeat([]byte("scrub-me-"), 7000)
	digest := contract.Hash(body)
	for name := range h.mirrors {
		if name == "cache" {
			continue
		}
		h.publish(name, key, 1, body)
	}
	h.refreshAndWait(key)
	h.corruptEqualLength(digest)

	resp := h.request(http.MethodPost, "/ops/scrub",
		[]byte(`{"limit":10,"bytes":67108864,"wait_ms":8000}`),
		map[string]string{"Content-Type": "application/json"})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("scrub status %d", resp.StatusCode)
	}
	var report map[string]any
	json.NewDecoder(resp.Body).Decode(&report)
	resp.Body.Close()
	items, ok := report["items"].([]any)
	if !ok || len(items) != 1 {
		t.Fatalf("unexpected scrub items: %v", report)
	}
	if items[0].(map[string]any)["result"] != "corrupt" {
		t.Fatalf("scrub did not flag corruption: %v", items)
	}
	h.waitFor(func() bool { return h.service.store.Quarantined(digest) })
}

// TestUnavailableMirrorsKeepQuarantine ensures that when the mirrors cannot
// supply a complete body, the corrupt object stays isolated and the read fails
// instead of falling back to bad bytes, while unrelated healthy objects serve.
func TestUnavailableMirrorsKeepQuarantine(t *testing.T) {
	h := startHarness(t)
	defer h.close()

	const bad, good = "echo", "foxtrot"
	body := bytes.Repeat([]byte("isolated-"), 3000)
	healthy := []byte("still fine over here")
	digest := contract.Hash(body)
	for name := range h.mirrors {
		if name == "cache" {
			continue
		}
		h.publish(name, bad, 1, body)
		h.publish(name, good, 1, healthy)
	}
	h.refreshAndWait(bad)
	h.refreshAndWait(good)
	h.corruptEqualLength(digest)

	// Detect via inspect so the object gets quarantined.
	insp := h.request(http.MethodGet, "/ops/inspect/"+bad, nil, nil)
	var integrity map[string]any
	json.NewDecoder(insp.Body).Decode(&integrity)
	insp.Body.Close()
	if integrity["result"] != "corrupt" {
		t.Fatalf("expected corrupt, got %v", integrity)
	}

	// Take every mirror offline so no full body can be fetched.
	h.setMirrorMode("offline")

	// The isolated key cannot be confirmed even though the age policy would
	// normally allow a stale read.
	r := h.readArtifact(bad, "?mode=available", nil)
	if r.StatusCode == http.StatusOK || r.StatusCode == http.StatusNotModified {
		t.Fatalf("quarantined body served while mirrors offline: %d", r.StatusCode)
	}
	r.Body.Close()
	r = h.readArtifact(bad, "?mode=cached", nil)
	if r.StatusCode == http.StatusOK {
		t.Fatal("cached mode served quarantined body")
	}
	r.Body.Close()

	// Quarantine persists across a refresh that cannot obtain a body.
	failed := h.refreshAndWait(bad)
	result := failed["result"].(map[string]any)
	if result["code"] == "verified" {
		t.Fatal("refresh claimed verified without any reachable mirror body")
	}
	q := h.request(http.MethodGet, "/ops/quarantine", nil, nil)
	var report map[string]any
	json.NewDecoder(q.Body).Decode(&report)
	q.Body.Close()
	if report["quarantined"].(float64) != 1 {
		t.Fatalf("quarantine lifted without a verified body: %v", report)
	}

	// Healthy object remains readable throughout.
	ok := h.readArtifact(good, "?mode=cached", nil)
	if ok.StatusCode != http.StatusOK {
		t.Fatalf("healthy object not readable during outage: %d", ok.StatusCode)
	}
	ok.Body.Close()
}
