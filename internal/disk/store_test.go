package disk

import (
	"bytes"
	"io"
	"os"
	"testing"
	"time"

	"cachequorum/internal/contract"
)

func put(t *testing.T, s *Store, key string, gen uint64, body []byte) contract.Version {
	t.Helper()
	start := time.Now().UTC()
	v := contract.Version{Artifact: contract.Artifact{Key: key, Generation: gen, Digest: contract.Hash(body),
		Size: int64(len(body)), Published: start}, Verified: start, Sources: []string{"ash", "birch"}, PolicyRevision: 1}
	staged, n, err := s.Stage(v.Artifact, bytes.NewReader(body))
	if err != nil || n != v.Size {
		t.Fatalf("stage %d, %v", n, err)
	}
	defer staged.Close()
	if err := s.Install(v, staged); err != nil {
		t.Fatal(err)
	}
	return v
}
func TestSweepingPreservesBorrowedAndSharedBodies(t *testing.T) {
	home := t.TempDir()
	s, err := Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	shared := []byte("shared-body")
	old := put(t, s, "main", 1, shared)
	put(t, s, "other", 1, shared)
	lease, err := s.Borrow("main", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	put(t, s, "main", 2, []byte("replacement"))
	now := time.Now().Add(time.Second)
	options := SweepOptions{Keep: 1, DeleteLimit: 8}
	report, err := s.Sweep(now, options)
	if err != nil || report.DeferredReaders != 1 || report.RemovedObjects != 0 {
		t.Fatalf("%+v %v", report, err)
	}
	data, err := io.ReadAll(lease.Reader(0, int64(len(shared))))
	if err != nil || !bytes.Equal(data, shared) {
		t.Fatalf("%q %v", data, err)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	report, err = s.Sweep(now, options)
	if err != nil || report.RemovedReceipts != 1 || report.RemovedObjects != 0 {
		t.Fatalf("%+v %v", report, err)
	}
	put(t, s, "other", 2, []byte("separate replacement"))
	report, err = s.Sweep(now.Add(time.Second), options)
	if err != nil || report.RemovedObjects != 1 || report.RemovedBytes != int64(len(shared)) {
		t.Fatalf("%+v %v", report, err)
	}
	if _, err := os.Stat(s.object(old.Digest)); !os.IsNotExist(err) {
		t.Fatal("retired object still present")
	}
	s, err = Open(home, contract.MaxObject, 30)
	if err != nil {
		t.Fatal(err)
	}
	v, ok := s.Current("main")
	if !ok || v.Generation != 2 {
		t.Fatalf("unexpected reopened version %+v", v)
	}
}
