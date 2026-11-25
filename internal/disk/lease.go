package disk

import (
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
	s.mu.Lock()
	defer s.mu.Unlock()
	state := s.keys[key]
	if state == nil {
		return nil, contract.ErrMissing
	}
	v := state.current
	if generation != 0 {
		v = state.versions[generation]
	}
	if v.Generation == 0 {
		return nil, contract.ErrMissing
	}
	file, err := os.Open(s.object(v.Digest))
	if contract.IsMissing(err) {
		return nil, contract.ErrMissing
	}
	if err != nil {
		return nil, err
	}
	st, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if st.Size() != v.Size || !st.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("%w: invalid cached body", contract.ErrCorrupt)
	}
	identity := versionID{key: key, generation: v.Generation}
	s.pinned[v.Digest]++
	s.readers[identity]++
	return &Lease{store: s, file: file, Version: v.Clone(), identity: identity, digest: v.Digest}, nil
}
