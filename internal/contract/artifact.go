package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

const (
	MaxObject        = 64 << 20
	MaxKeyBytes      = 112
	DefaultPage      = 100
	MaxPage          = 500
	DigestHeader     = "X-Cq-SHA256"
	GenerationHeader = "X-Cq-Generation"
	SizeHeader       = "X-Cq-Size"
	KeyHeader        = "X-Cq-Key"
	MirrorHeader     = "X-Cq-Mirror"
)

var (
	ErrInvalid     = errors.New("invalid input")
	ErrMissing     = errors.New("artifact not found")
	ErrConflict    = errors.New("artifact conflict")
	ErrDisputed    = errors.New("generation disputed by contradictory mirror bytes")
	ErrLimit       = errors.New("resource limit")
	ErrUnavailable = errors.New("source unavailable")
	ErrCorrupt     = errors.New("artifact failed verification")
)

// DisputeCode is the stable JSON error code used when a read or refresh
// touches a generation whose mirrors returned different bytes.
const DisputeCode = "generation-disputed"

type Artifact struct {
	Key        string    `json:"key"`
	Generation uint64    `json:"generation"`
	Digest     string    `json:"sha256"`
	Size       int64     `json:"size"`
	Published  time.Time `json:"published"`
}

func ValidName(s string, max int) bool {
	if len(s) == 0 || len(s) > max {
		return false
	}
	for i, c := range []byte(s) {
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || i > 0 && (c == '-' || c == '_' || c == '.') {
			continue
		}
		return false
	}
	return true
}
func Key(s string) error {
	if !ValidName(s, MaxKeyBytes) {
		return fmt.Errorf("%w: invalid artifact key %q", ErrInvalid, s)
	}
	return nil
}
func ValidDigest(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for _, c := range []byte(s) {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
func (a Artifact) Check() error {
	if err := Key(a.Key); err != nil {
		return err
	}
	if a.Generation == 0 || a.Size < 0 || a.Size > MaxObject || !ValidDigest(a.Digest) || a.Published.IsZero() {
		return fmt.Errorf("%w: incomplete artifact metadata", ErrInvalid)
	}
	return nil
}
func (a Artifact) SameBytes(b Artifact) bool { return a.Size == b.Size && a.Digest == b.Digest }
func (a Artifact) SameVersion(b Artifact) bool {
	return a.Key == b.Key && a.Generation == b.Generation && a.SameBytes(b)
}
func (a Artifact) ETag() string {
	return fmt.Sprintf("\"cq-%d-%s\"", a.Generation, a.Digest)
}
func (a Artifact) FileLabel() string {
	return strconv.FormatUint(a.Generation, 10)
}
func (a Artifact) CopyVerified(w io.Writer, r io.Reader) (int64, error) {
	if err := a.Check(); err != nil {
		return 0, err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), io.LimitReader(r, a.Size+1))
	if err != nil {
		return n, err
	}
	if n != a.Size || hex.EncodeToString(h.Sum(nil)) != a.Digest {
		return n, fmt.Errorf("%w: length or digest differs for %s generation %d", ErrCorrupt, a.Key, a.Generation)
	}
	return n, nil
}
func Hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type Version struct {
	Artifact
	Verified       time.Time `json:"verified"`
	Sources        []string  `json:"sources"`
	PolicyRevision uint64    `json:"policy_revision"`
}

func (v Version) Check() error {
	if err := v.Artifact.Check(); err != nil {
		return err
	}
	if v.Verified.IsZero() || v.PolicyRevision == 0 || len(v.Sources) == 0 {
		return fmt.Errorf("%w: missing verification receipt", ErrInvalid)
	}
	prev := ""
	for _, s := range v.Sources {
		if !ValidName(s, 32) || s <= prev {
			return fmt.Errorf("%w: verification source order", ErrInvalid)
		}
		prev = s
	}
	return nil
}
func (v Version) Clone() Version {
	v.Sources = append([]string(nil), v.Sources...)
	return v
}
func (v Version) Age(now time.Time) time.Duration {
	if now.Before(v.Verified) {
		return 0
	}
	return now.Sub(v.Verified)
}
func (v Version) SourceList() string { return strings.Join(v.Sources, ",") }
