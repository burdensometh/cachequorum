package disk

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"

	"cachequorum/internal/contract"
)

type Integrity struct {
	Key        string `json:"key"`
	Generation uint64 `json:"generation"`
	Digest     string `json:"sha256"`
	BytesRead  int64  `json:"bytes_read"`
	Result     string `json:"result"`
}
type checkedReader struct {
	ctx context.Context
	io.Reader
}

func (r checkedReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}
func (s *Store) Inspect(ctx context.Context, key string, generation uint64) (Integrity, error) {
	lease, err := s.Borrow(key, generation)
	if errors.Is(err, contract.ErrCorrupt) {
		// Borrow performs full digest verification and has already isolated the
		// failing object, including every other key sharing its content digest.
		v, _ := s.Current(key)
		return Integrity{Key: key, Generation: generation, Digest: v.Digest, Result: "corrupt"}, nil
	}
	if err != nil {
		return Integrity{}, err
	}
	defer lease.Close()
	v := lease.Version
	output := Integrity{Key: key, Generation: v.Generation, Digest: v.Digest}
	n, err := v.CopyVerified(io.Discard, checkedReader{ctx: ctx, Reader: lease.Reader(0, v.Size)})
	output.BytesRead = n
	if errors.Is(err, contract.ErrCorrupt) {
		if qerr := s.Quarinate(v.Digest, v.Size, "inspect", key, n); qerr != nil {
			return output, qerr
		}
		output.Result = "corrupt"
		return output, nil
	}
	if err != nil {
		return output, err
	}
	output.Result = "verified"
	return output, nil
}

// VerifyPresent re-hashes an installed content object against its receipt.
// Presence alone (name and size) never proves integrity: an equal-length
// corruption keeps the size check valid while changing the digest. On
// mismatch the object is quarantined and ErrCorrupt is returned so callers
// must fetch a freshly verified replacement.
func (s *Store) VerifyPresent(a contract.Artifact) error {
	s.mu.Lock()
	if s.quarantine[a.Digest] != nil {
		s.mu.Unlock()
		return fmt.Errorf("%w: isolated cached body", contract.ErrCorrupt)
	}
	file, err := os.Open(s.object(a.Digest))
	s.mu.Unlock()
	if contract.IsMissing(err) {
		return contract.ErrMissing
	}
	if err != nil {
		return err
	}
	defer file.Close()
	st, err := file.Stat()
	if err == nil && (st.Size() != a.Size || !st.Mode().IsRegular()) {
		err = fmt.Errorf("%w: invalid cached body", contract.ErrCorrupt)
	}
	if err != nil {
		_ = s.Quarinate(a.Digest, a.Size, "size-mismatch", a.Key, 0)
		return err
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(file, a.Size+1))
	if err == nil && (n != a.Size || hex.EncodeToString(h.Sum(nil)) != a.Digest) {
		err = fmt.Errorf("%w: length or digest differs for %s", contract.ErrCorrupt, a.Key)
	}
	if err != nil {
		if errors.Is(err, contract.ErrCorrupt) {
			_ = s.Quarinate(a.Digest, a.Size, "refresh-verify", a.Key, n)
		}
		return err
	}
	return nil
}
