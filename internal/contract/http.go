package contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func Decode(w http.ResponseWriter, r *http.Request, max int64, out any) error {
	r.Body = http.MaxBytesReader(w, r.Body, max)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return EndJSON(dec)
}
func EndJSON(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: expected exactly one document", ErrInvalid)
	}
	return nil
}
func JSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

type Failure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func Error(w http.ResponseWriter, status int, code string, err error) {
	JSON(w, status, Failure{Code: code, Message: err.Error()})
}
func ReplyError(w http.ResponseWriter, err error) {
	status, code := http.StatusInternalServerError, "internal"
	switch {
	case errors.Is(err, ErrMissing):
		status, code = http.StatusNotFound, "missing"
	case errors.Is(err, ErrInvalid):
		status, code = http.StatusBadRequest, "invalid"
	case errors.Is(err, ErrDisputed):
		status, code = http.StatusConflict, DisputeCode
	case errors.Is(err, ErrConflict):
		status, code = http.StatusConflict, "conflict"
	case errors.Is(err, ErrLimit):
		status, code = http.StatusTooManyRequests, "limit"
	case errors.Is(err, ErrUnavailable):
		status, code = http.StatusServiceUnavailable, "unavailable"
	case errors.Is(err, ErrCorrupt):
		status, code = http.StatusBadGateway, "corrupt"
	}
	Error(w, status, code, err)
}
func WriteArtifact(h http.Header, a Artifact) {
	h.Set(KeyHeader, a.Key)
	h.Set(GenerationHeader, strconv.FormatUint(a.Generation, 10))
	h.Set(DigestHeader, a.Digest)
	h.Set(SizeHeader, strconv.FormatInt(a.Size, 10))
	h.Set("X-Cq-Published", a.Published.Format(time.RFC3339Nano))
	h.Set("ETag", a.ETag())
}
func ReadArtifact(h http.Header) (Artifact, error) {
	g, err := strconv.ParseUint(h.Get(GenerationHeader), 10, 64)
	if err != nil {
		return Artifact{}, fmt.Errorf("%w: invalid source generation", ErrCorrupt)
	}
	size, err := strconv.ParseInt(h.Get(SizeHeader), 10, 64)
	if err != nil {
		return Artifact{}, fmt.Errorf("%w: invalid source size", ErrCorrupt)
	}
	published, err := time.Parse(time.RFC3339Nano, h.Get("X-Cq-Published"))
	if err != nil {
		return Artifact{}, fmt.Errorf("%w: invalid source publication time", ErrCorrupt)
	}
	a := Artifact{Key: h.Get(KeyHeader), Generation: g, Digest: h.Get(DigestHeader), Size: size, Published: published}
	if err := a.Check(); err != nil {
		return Artifact{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return a, nil
}

func OptionalUint(raw string, fallback, max uint64) (uint64, error) {
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || n > max {
		return 0, fmt.Errorf("%w: expected an unsigned value up to %d", ErrInvalid, max)
	}
	return n, nil
}
func QueryInt(r *http.Request, key string, fallback, max int) (int, error) {
	n, err := OptionalUint(r.URL.Query().Get(key), uint64(fallback), uint64(max))
	return int(n), err
}
func MatchETag(raw, target string) bool {
	for _, tag := range entityTags(raw) {
		if tag == "*" || strings.TrimPrefix(tag, "W/") == target {
			return true
		}
	}
	return false
}
