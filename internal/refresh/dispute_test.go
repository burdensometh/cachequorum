package refresh

import (
	"errors"
	"testing"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/mirror"
)

func disputeVote(name string, generation uint64, body string) vote {
	a := contract.Artifact{Key: "k", Generation: generation, Digest: contract.Hash([]byte(body)),
		Size: int64(len(body)), Published: time.Now()}
	return vote{source: mirror.Source{Name: name}, a: a}
}

func TestDetectDisputeSameGenerationBytes(t *testing.T) {
	now := time.Now()
	// Three mirrors, same generation 7, two different byte contents.
	votes := []vote{
		disputeVote("ash", 7, "alpha-bytes"),
		disputeVote("birch", 7, "alpha-bytes"),
		disputeVote("cedar", 7, "beta-bytes"),
	}
	d := DetectDispute("k", votes, 3, now)
	if d == nil {
		t.Fatal("expected a dispute for same-generation divergent bytes")
	}
	if d.Generation != 7 || d.Key != "k" || d.Revision != 3 {
		t.Fatalf("unexpected dispute record: %+v", d)
	}
	if len(d.Generations) != 1 || len(d.Generations[0].Variants) != 2 {
		t.Fatalf("expected two variants, got %+v", d.Generations)
	}
	// The two agreeing sources must be grouped on the alpha variant.
	var alpha *DisputeVariant
	for i := range d.Generations[0].Variants {
		v := d.Generations[0].Variants[i]
		if v.Digest == contract.Hash([]byte("alpha-bytes")) {
			alpha = &v
		}
	}
	if alpha == nil || len(alpha.Sources) != 2 || alpha.Sources[0] != "ash" || alpha.Sources[1] != "birch" {
		t.Fatalf("alpha variant sources wrong: %+v", alpha)
	}
	if !errors.Is(DisputeError(d), contract.ErrDisputed) {
		t.Fatal("dispute error must wrap contract.ErrDisputed")
	}
}

func TestDetectDisputeIgnoresCleanAndFailedVotes(t *testing.T) {
	now := time.Now()
	clean := []vote{
		disputeVote("ash", 1, "same"),
		disputeVote("birch", 1, "same"),
		disputeVote("cedar", 1, "same"),
	}
	if d := DetectDispute("k", clean, 1, now); d != nil {
		t.Fatalf("clean quorum must not be a dispute: %+v", d)
	}
	withFailures := []vote{
		disputeVote("ash", 2, "one"),
		{source: mirror.Source{Name: "birch"}, err: contract.ErrMissing},
		{source: mirror.Source{Name: "cedar"}, err: errors.New("boom")},
	}
	if d := DetectDispute("k", withFailures, 1, now); d != nil {
		t.Fatalf("single successful vote cannot dispute: %+v", d)
	}
	// Cross-generation divergence is not a same-generation dispute.
	crossGen := []vote{
		disputeVote("ash", 1, "old"),
		disputeVote("birch", 2, "new"),
		disputeVote("cedar", 2, "new"),
	}
	if d := DetectDispute("k", crossGen, 1, now); d != nil {
		t.Fatalf("generation divergence must not create a generation dispute: %+v", d)
	}
}

func TestDisputeRegistryLifecycle(t *testing.T) {
	e := New(nil, nil, nil, nil, nil)
	now := time.Now()
	first := DetectDispute("k", []vote{
		disputeVote("ash", 2, "a"), disputeVote("birch", 2, "b"),
	}, 1, now)
	recorded := e.rememberDispute(first)
	if recorded.Generation != 2 || e.Dispute("k") == nil {
		t.Fatal("dispute not recorded")
	}
	// A later ballot where gen 2 happens to agree still keeps the quarantine:
	// the disputed generation is only released by a higher verified generation.
	cleanLater := DetectDispute("k", []vote{
		disputeVote("ash", 2, "a"), disputeVote("birch", 2, "a"), disputeVote("cedar", 2, "a"),
	}, 2, now.Add(time.Second))
	if cleanLater != nil {
		t.Fatal("expected no fresh divergence")
	}
	if d := e.disputeForGeneration("k", 2); d == nil {
		t.Fatal("disputed generation must remain quarantined after re-convergence")
	}
	if d := e.oldGenerationDispute("k", 1); d == nil || d.Generation != 2 {
		t.Fatalf("gen 1 must be marked old under dispute: %+v", d)
	}
	if d := e.oldGenerationDispute("k", 2); d != nil {
		t.Fatal("the disputed generation itself must not be marked as merely old")
	}
	// A higher consensus generation resolves the key's dispute.
	if !e.resolveDispute("k", 3) {
		t.Fatal("higher generation should resolve dispute")
	}
	if e.Dispute("k") != nil {
		t.Fatal("dispute should be cleared after higher verified generation")
	}
	if e.resolveDispute("other", 1) {
		t.Fatal("resolving an unknown key must report false")
	}
}

func TestConditionalDisputeMatchesETagGeneration(t *testing.T) {
	e := New(nil, nil, nil, nil, nil)
	d := DetectDispute("k", []vote{
		disputeVote("ash", 4, "x"), disputeVote("birch", 4, "y"),
	}, 1, time.Now())
	e.rememberDispute(d)
	etag := contract.Artifact{Generation: 4, Digest: contract.Hash([]byte("x"))}.ETag()
	if got := e.ConditionalDispute("k", etag, ""); got == nil || got.Generation != 4 {
		t.Fatalf("If-Match on disputed gen must match: %+v", got)
	}
	if got := e.ConditionalDispute("k", "", `W/"cq-1-`+contract.Hash([]byte("old"))+`"`); got != nil {
		t.Fatal("weak tag for another generation must not match")
	}
	if got := e.ConditionalDispute("other", etag, ""); got != nil {
		t.Fatal("dispute state is per key")
	}
}

func TestConditionalGenerationsParsing(t *testing.T) {
	g := contract.ConditionalGenerations(
		`"cq-3-`+contract.Hash([]byte("a"))+`", "cq-1-`+contract.Hash([]byte("b"))+`"`,
		`W/"cq-3-`+contract.Hash([]byte("a"))+`"`,
	)
	if len(g) != 2 || g[0] != 1 || g[1] != 3 {
		t.Fatalf("unexpected generations: %v", g)
	}
	if _, ok := contract.GenerationFromETag(`"not-cq"`); ok {
		t.Fatal("non-CacheQuorum ETag must not parse")
	}
}
