package disk

import (
	"context"
	"errors"
	"io"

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
	if err != nil {
		return Integrity{}, err
	}
	defer lease.Close()
	v := lease.Version
	output := Integrity{Key: key, Generation: v.Generation, Digest: v.Digest}
	n, err := v.CopyVerified(io.Discard, checkedReader{ctx: ctx, Reader: lease.Reader(0, v.Size)})
	output.BytesRead = n
	if errors.Is(err, contract.ErrCorrupt) {
		output.Result = "corrupt"
		return output, nil
	}
	if err != nil {
		return output, err
	}
	output.Result = "verified"
	return output, nil
}
