package disk

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"

	"cachequorum/internal/contract"
)

type Lease struct {
	store    *Store
	file     *os.File
	Version  contract.Version
	identity versionID
	digest   string
	once     sync.Once
	err      error
}

func (l *Lease) Reader(start, length int64) *io.SectionReader {
	return io.NewSectionReader(l.file, start, length)
}

// CopyVerifiedTo streams the full body to w while recomputing its SHA-256. A
// digest or length mismatch means the on-disk object decayed even though it
// passed Borrow's size check (equal-length corruption). The object is
// quarantined so every key sharing it stops serving bytes, and ErrCorrupt is
// returned. Callers that must not commit an HTTP status on a bad body should
// direct this at a buffer and only write the response once verification passes.
func (l *Lease) CopyVerifiedTo(w io.Writer) (int64, error) {
	v := l.Version
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), l.Reader(0, v.Size))
	if err == nil && (n != v.Size || hex.EncodeToString(h.Sum(nil)) != v.Digest) {
		err = fmt.Errorf("%w: streamed body failed verification for %s generation %d",
			contract.ErrCorrupt, v.Key, v.Generation)
	}
	if errors.Is(err, contract.ErrCorrupt) {
		_ = l.store.Quarinate(v.Digest, v.Size, "read-verify", v.Key, n)
	}
	return n, err
}
func (l *Lease) Close() error {
	l.once.Do(func() {
		l.err = l.file.Close()
		s := l.store
		s.mu.Lock()
		defer s.mu.Unlock()
		s.pinned[l.digest]--
		if s.pinned[l.digest] == 0 {
			delete(s.pinned, l.digest)
		}
		s.readers[l.identity]--
		if s.readers[l.identity] == 0 {
			delete(s.readers, l.identity)
		}
	})
	return l.err
}
func (s *Store) Borrow(key string, generation uint64) (*Lease, error) {
	v, err := s.borrowVersion(key, generation)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(s.object(v.Digest))
	if contract.IsMissing(err) {
		return nil, contract.ErrMissing
	}
	if err != nil {
		return nil, err
	}
	st, err := file.Stat()
	if err == nil && (st.Size() != v.Size || !st.Mode().IsRegular()) {
		err = fmt.Errorf("%w: invalid cached body", contract.ErrCorrupt)
	}
	if err != nil {
		_ = file.Close()
		_ = s.Quarinate(v.Digest, v.Size, "size-mismatch", key, 0)
		return nil, err
	}
	// Full digest verification before any lease is granted. Size and name alone
	// cannot detect equal-length decay, and every read mode (full, range, HEAD,
	// conditional, cached) funnels through Borrow, so one check protects them
	// all. The expensive hash runs without holding the store lock; a concurrent
	// quarantine is re-checked under lock before the lease is published.
	h := sha256.New()
	n, hashErr := io.Copy(h, io.LimitReader(file, v.Size+1))
	if hashErr == nil && (n != v.Size || hex.EncodeToString(h.Sum(nil)) != v.Digest) {
		hashErr = fmt.Errorf("%w: cached body failed verification", contract.ErrCorrupt)
	}
	if hashErr != nil {
		_ = file.Close()
		if errors.Is(hashErr, contract.ErrCorrupt) {
			_ = s.Quarinate(v.Digest, v.Size, "borrow-verify", key, n)
		}
		return nil, hashErr
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, err
	}
	return s.publishLease(key, file, v)
}

// borrowVersion snapshots the requested version under the lock, refusing any
// key whose current body is already isolated.
func (s *Store) borrowVersion(key string, generation uint64) (contract.Version, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.keys[key]
	if state == nil {
		return contract.Version{}, contract.ErrMissing
	}
	v := state.current
	if generation != 0 {
		v = state.versions[generation]
	}
	if v.Generation == 0 {
		return contract.Version{}, contract.ErrMissing
	}
	if s.quarantine[v.Digest] != nil {
		return contract.Version{}, fmt.Errorf("%w: isolated cached body", contract.ErrCorrupt)
	}
	return v.Clone(), nil
}

// publishLease re-validates the verified file under the lock. A body isolated
// while the hash was in flight is rejected so no lease ever covers a bad object.
func (s *Store) publishLease(key string, file *os.File, v contract.Version) (*Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.quarantine[v.Digest] != nil {
		_ = file.Close()
		return nil, fmt.Errorf("%w: isolated cached body", contract.ErrCorrupt)
	}
	identity := versionID{key: key, generation: v.Generation}
	s.pinned[v.Digest]++
	s.readers[identity]++
	return &Lease{store: s, file: file, Version: v.Clone(), identity: identity, digest: v.Digest}, nil
}
