package disk

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cachequorum/internal/contract"
)

func blobPaths(t *testing.T, s *Store) []string {
	t.Helper()
	entries, err := os.ReadDir(s.objects())
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, filepath.Join(s.objects(), e.Name()))
	}
	return out
}

func receiptsOnDisk(t *testing.T, s *Store, key string) int {
	t.Helper()
	entries, err := os.ReadDir(s.keyDir(key))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if e.Name() != "head.json" && filepath.Ext(e.Name()) == ".json" {
			n++
		}
	}
	return n
}

// PreviewSweep must never modify the disk: neither receipts nor bodies,
// and a second preview returns the identical fingerprint.
func TestPreviewSweepIsReadOnly(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	shared := []byte("shared-body")
	put(t, s, "main", 1, shared)
	put(t, s, "other", 1, shared)
	put(t, s, "main", 2, []byte("replacement"))
	now := time.Now().Add(time.Second)
	opts := SweepOptions{Keep: 1, DeleteLimit: 8}

	before := blobPaths(t, s)
	plan, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	if plan.StateToken != again.StateToken {
		t.Fatalf("fingerprint changed across read-only previews: %s vs %s", plan.StateToken, again.StateToken)
	}
	after := blobPaths(t, s)
	if len(after) != len(before) {
		t.Fatalf("preview altered object directory: %v -> %v", before, after)
	}
	if got := receiptsOnDisk(t, s, "main"); got != 1 {
		t.Fatalf("preview altered receipts, remaining=%d", got)
	}
	if plan.RemovedReceipts != 1 || plan.RemovedObjects != 0 || plan.RemovedBytes != 0 {
		t.Fatalf("preview must not count removals as executed: %+v", plan)
	}
}

// With a receipt limit, a shared body whose last reference is not among
// the dropped receipts must not appear in the plan's object list.
func TestPreviewRespectsReceiptLimitBeforeSharedBodies(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	bodyA := []byte("body-a")
	bodyB := []byte("body-b")
	bodyC := []byte("body-c")
	// Three retired generations across three keys, limit removes one.
	put(t, s, "alpha", 1, bodyA)
	put(t, s, "alpha", 2, []byte("alpha-new"))
	put(t, s, "bravo", 1, bodyB)
	put(t, s, "bravo", 2, []byte("bravo-new"))
	put(t, s, "charlie", 1, bodyC)
	put(t, s, "charlie", 2, []byte("charlie-new"))
	now := time.Now().Add(time.Second)

	plan, err := s.PreviewSweep(now, SweepOptions{Keep: 1, DeleteLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Receipts) != 1 {
		t.Fatalf("expected one receipt in plan, got %d: %+v", len(plan.Receipts), plan.Receipts)
	}
	if plan.Receipts[0].Key != "alpha" || plan.Receipts[0].Generation != 1 {
		t.Fatalf("limit should pick the first sorted key, got %+v", plan.Receipts[0])
	}
	if len(plan.Objects) != 1 {
		t.Fatalf("expected exactly the alpha body to be reclaimable, got %+v", plan.Objects)
	}
	if plan.Objects[0].Digest != contract.Hash(bodyA) || plan.Objects[0].Bytes != int64(len(bodyA)) {
		t.Fatalf("wrong object in plan: %+v", plan.Objects[0])
	}
	if plan.RemovedBytes != int64(len(bodyA)) {
		t.Fatalf("removed bytes %d want %d", plan.RemovedBytes, len(bodyA))
	}
}

// A body shared by two retained receipts stays until the last reference
// disappears, even when both receipts are eligible in separate runs.
func TestCommitWaitsForLastSharedReference(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	shared := []byte("shared-body")
	old := put(t, s, "main", 1, shared)
	put(t, s, "other", 1, shared)
	put(t, s, "main", 2, []byte("replacement"))
	put(t, s, "other", 2, []byte("other-replacement"))
	now := time.Now().Add(time.Second)
	opts := SweepOptions{Keep: 1, DeleteLimit: 8}

	plan, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Receipts) != 2 {
		t.Fatalf("two retired receipts expected, got %+v", plan.Receipts)
	}
	if len(plan.Objects) != 1 || plan.Objects[0].Digest != old.Digest {
		t.Fatalf("shared body should be reclaimed once, got %+v", plan.Objects)
	}
	report, err := s.CommitSweep(plan)
	if err != nil {
		t.Fatal(err)
	}
	if report.RemovedReceipts != 2 || report.RemovedObjects != 1 || report.RemovedBytes != int64(len(shared)) {
		t.Fatalf("unexpected commit report %+v", report)
	}
	if _, err := os.Stat(s.object(old.Digest)); !os.IsNotExist(err) {
		t.Fatal("shared body still present after last reference dropped")
	}
}

// If a read lease opens between preview and commit, the fingerprint
// changes and the commit must refuse without deleting anything.
func TestCommitConflictsWhenLeaseAppears(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	shared := []byte("shared-body")
	old := put(t, s, "main", 1, shared)
	put(t, s, "main", 2, []byte("replacement"))
	now := time.Now().Add(time.Second)
	opts := SweepOptions{Keep: 1, DeleteLimit: 8}

	plan, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := s.Borrow("main", old.Generation)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()

	report, err := s.CommitSweep(plan)
	if !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("expected conflict, got report=%+v err=%v", report, err)
	}
	if !report.Stale {
		t.Fatal("conflict report must flag stale=true")
	}
	if report.RemovedReceipts != 0 || report.RemovedObjects != 0 {
		t.Fatalf("conflicting commit removed files: %+v", report)
	}
	if _, err := os.Stat(s.receipt(old.Artifact)); err != nil {
		t.Fatalf("receipt must survive a refused commit: %v", err)
	}
	if _, err := os.Stat(s.object(old.Digest)); err != nil {
		t.Fatalf("body must survive a refused commit: %v", err)
	}

	// While the lease is open a fresh preview sees the reader and
	// therefore carries a different fingerprint and no removal.
	blocked, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	if blocked.StateToken == plan.StateToken {
		t.Fatal("an open read lease must change the fingerprint")
	}
	if len(blocked.Objects) != 0 || blocked.DeferredReaders != 1 {
		t.Fatalf("leased body must be deferred, got %+v", blocked)
	}

	// After the lease closes the cache returns to the previewed state,
	// so the original plan commits cleanly without re-previewing.
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CommitSweep(plan); err != nil {
		t.Fatalf("plan should commit once the state matches again: %v", err)
	}
	if _, err := os.Stat(s.object(old.Digest)); !os.IsNotExist(err) {
		t.Fatal("body should be gone after valid commit")
	}
}

// A new installation between preview and commit changes the retained
// receipt set, so the stale token is rejected and nothing is removed.
func TestCommitConflictsWhenNewReferenceInstalled(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	old := put(t, s, "main", 1, []byte("first-body"))
	put(t, s, "main", 2, []byte("second-body"))
	now := time.Now().Add(time.Second)
	opts := SweepOptions{Keep: 1, DeleteLimit: 8}

	plan, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	// A brand new key installs a body, mutating the fingerprint.
	put(t, s, "newcomer", 1, []byte("new-body"))

	report, err := s.CommitSweep(plan)
	if !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("expected conflict, got report=%+v err=%v", report, err)
	}
	if report.RemovedReceipts != 0 || report.RemovedObjects != 0 {
		t.Fatalf("refused commit must not remove files: %+v", report)
	}
	if _, err := os.Stat(s.receipt(old.Artifact)); err != nil {
		t.Fatalf("receipt must survive refused commit: %v", err)
	}
}

// A token from one preview cannot commit a different plan's contents:
// the fingerprint guards both the option-independent state and the
// exact receipts/bodies the operator approved.
func TestCommitRejectsTokenMismatchAfterAnotherSweep(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, "main", 1, []byte("first-body"))
	put(t, s, "main", 2, []byte("second-body"))
	now := time.Now().Add(time.Second)
	opts := SweepOptions{Keep: 1, DeleteLimit: 8}

	plan, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	// A concurrent sweep advances the on-disk state.
	if _, err := s.Sweep(now, opts); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CommitSweep(plan); !errors.Is(err, contract.ErrConflict) {
		t.Fatal("reusing an old token after a sweep must conflict")
	}
}

// The dry-run legacy entry point reports the exact post-limit numbers
// and leaves every file in place.
func TestSweepDryRunMatchesPlanAndDoesNotMutate(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("dry-run-body")
	put(t, s, "main", 1, body)
	put(t, s, "main", 2, []byte("current"))
	now := time.Now().Add(time.Second)
	opts := SweepOptions{Keep: 1, DeleteLimit: 8, DryRun: true}

	before := blobPaths(t, s)
	plan, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	report, err := s.Sweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	if report.ReclaimableObjects != plan.ReclaimableObjects || report.ReclaimableBytes != plan.ReclaimableBytes {
		t.Fatalf("dry run %+v disagrees with plan %+v", report, plan)
	}
	if report.RemovedReceipts != 0 || report.RemovedObjects != 0 || report.RemovedBytes != 0 {
		t.Fatalf("dry run must execute nothing: %+v", report)
	}
	if len(blobPaths(t, s)) != len(before) {
		t.Fatal("dry run changed object directory")
	}
}

// A fabricated plan must never reach the current head generation or a
// body that another retained receipt still references, even when the
// fingerprint check is bypassed with the live token.
func TestCommitRejectsHandCraftedUnsafePlan(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	current := put(t, s, "main", 1, []byte("live-body"))
	now := time.Now().Add(time.Second)
	opts := SweepOptions{Keep: 1, DeleteLimit: 8}
	live, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}

	forged := SweepPlan{
		Options:    opts,
		StateToken: live.StateToken,
		Receipts:   []ReceiptRemoval{{Key: "main", Generation: current.Generation, Digest: current.Digest}},
		Objects:    []ObjectRemoval{{Digest: current.Digest, Bytes: current.Size}},
	}
	if _, err := s.CommitSweep(forged); !errors.Is(err, contract.ErrInvalid) {
		t.Fatalf("head-generation plan must be rejected as invalid, got %v", err)
	}
	if _, err := os.Stat(s.head("main")); err != nil {
		t.Fatalf("current head must survive a rejected plan: %v", err)
	}
	if _, err := os.Stat(s.object(current.Digest)); err != nil {
		t.Fatalf("current body must survive a rejected plan: %v", err)
	}
}

// An object-only plan that names a body still referenced by a retained
// receipt is refused without touching the object directory.
func TestCommitRejectsRemovingReferencedBody(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	shared := []byte("shared-body")
	put(t, s, "main", 1, shared)
	put(t, s, "other", 1, shared)
	now := time.Now().Add(time.Second)
	opts := SweepOptions{Keep: 1, DeleteLimit: 8}
	live, err := s.PreviewSweep(now, opts)
	if err != nil {
		t.Fatal(err)
	}
	forged := SweepPlan{
		Options:    opts,
		StateToken: live.StateToken,
		Receipts:   []ReceiptRemoval{},
		Objects:    []ObjectRemoval{{Digest: contract.Hash(shared), Bytes: int64(len(shared))}},
	}
	if _, err := s.CommitSweep(forged); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("referenced-body plan must conflict, got %v", err)
	}
	if _, err := os.Stat(s.object(contract.Hash(shared))); err != nil {
		t.Fatalf("referenced body must survive: %v", err)
	}
}
