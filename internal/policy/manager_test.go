package policy

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"cachequorum/internal/contract"
)

func TestPolicyCASAndRollbackPreserveReaderSnapshots(t *testing.T) {
	path := filepath.Join(t.TempDir(), "policy.json")
	m, err := Open(path, 3, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	frozen, wake := m.Watch()
	global, prefix := 2000, 100
	rules := []Rule{{Prefix: "release", FreshMS: &prefix}}
	modified, err := m.Apply(Change{IfRevision: frozen.Revision, Patch: Patch{FreshMS: &global}, Rules: &rules}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-wake:
	default:
		t.Fatal("current change did not wake subscriber")
	}
	_, resolved, rule := m.Resolve("release-core")
	if rule != "release" || resolved.FreshMS != 100 || frozen.Settings.FreshMS != Defaults().FreshMS {
		t.Fatalf("invalid resolution %+v %s", resolved, rule)
	}
	global, prefix = 999, 999
	if _, err := m.Apply(Change{IfRevision: frozen.Revision}, time.Now()); !errors.Is(err, contract.ErrConflict) {
		t.Fatal(err)
	}
	undone, err := m.Rollback(Undo{IfRevision: modified.Revision, FromRevision: frozen.Revision}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Open(path, 3, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if got := restored.Current(); got.Revision != undone.Revision || got.Settings.FreshMS != Defaults().FreshMS || len(got.Rules) != 0 {
		t.Fatalf("reopen returned %+v", got)
	}
}
