package refresh

import (
	"testing"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/mirror"
)

func TestAgreementUsesDigestAndGeneration(t *testing.T) {
	published := time.Now()
	a := contract.Artifact{Key: "artifact", Generation: 3, Digest: contract.Hash([]byte("a")), Size: 1, Published: published}
	b := a
	b.Digest = contract.Hash([]byte("b"))
	old := a
	old.Generation = 2
	options := []vote{
		{source: mirror.Source{Name: "ash"}, a: a},
		{source: mirror.Source{Name: "birch"}, a: b},
		{source: mirror.Source{Name: "cedar"}, a: old},
	}
	if _, f := selectWinner(options, 2, contract.Version{}, false); f.Code != CodeNoQuorum {
		t.Fatalf("%+v", f)
	}
	options[1].a = a
	selected, f := selectWinner(options, 2, contract.Version{}, false)
	if f.Err != nil || !selected.meta.SameVersion(a) || len(selected.voters) != 2 {
		t.Fatalf("%+v, %+v", selected, f)
	}
	current := a
	current.Generation = 4
	if _, f := selectWinner(options, 2, contract.Version{Artifact: current}, false); f.Code != CodeOlder {
		t.Fatalf("%+v", f)
	}
	// Same generation with a healthy local body is a no-op, but a quarantined
	// local body must allow the mirror agreement to restore the original body.
	sameGen := contract.Version{Artifact: a}
	if _, f := selectWinner(options, 2, sameGen, true); f.Code != CodeOlder {
		t.Fatalf("healthy same-generation refresh should be a no-op, got %+v", f)
	}
	if group, f := selectWinner(options, 2, sameGen, false); f.Err != nil || !group.meta.SameVersion(a) {
		t.Fatalf("quarantined same-generation restore rejected: %+v", f)
	}
}
