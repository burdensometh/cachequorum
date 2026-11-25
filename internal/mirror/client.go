package mirror

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"cachequorum/internal/contract"
)

type Source struct {
	Name    string `json:"name"`
	Address string `json:"address"`
}

func ParseSources(values []string) ([]Source, error) {
	result := make([]Source, 0, len(values))
	names := make(map[string]struct{})
	addresses := make(map[string]struct{})
	for _, value := range values {
		name, address, ok := strings.Cut(value, "=")
		if !ok || !contract.ValidName(name, 32) {
			return nil, fmt.Errorf("%w: expected name=http://127.0.0.1:port", contract.ErrInvalid)
		}
		address, err := contract.LocalSource(address)
		if err != nil {
			return nil, err
		}
		if _, ok := names[name]; ok {
			return nil, fmt.Errorf("%w: duplicate mirror name %s", contract.ErrConflict, name)
		}
		if _, ok := addresses[address]; ok {
			return nil, fmt.Errorf("%w: duplicate mirror origin", contract.ErrConflict)
		}
		names[name] = struct{}{}
		addresses[address] = struct{}{}
		result = append(result, Source{Name: name, Address: address})
	}
	if len(result) != 3 {
		return nil, fmt.Errorf("%w: require three independent origins", contract.ErrInvalid)
	}
	return result, nil
}

type Client struct {
	http      *http.Client
	transport *http.Transport
}

func NewClient() *Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext: dialer.DialContext, DisableCompression: true, MaxIdleConns: 48,
		MaxIdleConnsPerHost: 12, MaxConnsPerHost: 64, IdleConnTimeout: 30 * time.Second,
		MaxResponseHeaderBytes: 16 << 10,
	}
	c := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Client{http: c, transport: transport}
}
func (c *Client) Close() { c.transport.CloseIdleConnections() }
func (c *Client) request(ctx context.Context, source Source, method, key string, generation uint64, etag string) (*http.Response, error) {
	path := source.Address + "/origin/" + key
	if generation != 0 {
		path += "?generation=" + strconv.FormatUint(generation, 10)
	}
	r, err := http.NewRequestWithContext(ctx, method, path, nil)
	if err != nil {
		return nil, err
	}
	if etag != "" {
		r.Header.Set("If-Match", etag)
	}
	resp, err := c.http.Do(r)
	if err != nil {
		return nil, errors.Join(contract.ErrUnavailable, err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		err := contract.ErrUnavailable
		if resp.StatusCode == http.StatusNotFound {
			err = contract.ErrMissing
		}
		if resp.StatusCode == http.StatusPreconditionFailed {
			err = contract.ErrConflict
		}
		return nil, fmt.Errorf("%w: %s returned %d", err, source.Name, resp.StatusCode)
	}
	if resp.Header.Get(contract.MirrorHeader) != source.Name {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%w: mirror label mismatch", contract.ErrCorrupt)
	}
	return resp, nil
}
func (c *Client) Probe(ctx context.Context, source Source, key string) (contract.Artifact, error) {
	resp, err := c.request(ctx, source, http.MethodHead, key, 0, "")
	if err != nil {
		return contract.Artifact{}, err
	}
	defer resp.Body.Close()
	a, err := contract.ReadArtifact(resp.Header)
	if err == nil && a.Key != key {
		err = fmt.Errorf("%w: wrong artifact key", contract.ErrCorrupt)
	}
	return a, err
}
func (c *Client) Fetch(ctx context.Context, source Source, a contract.Artifact) (io.ReadCloser, error) {
	resp, err := c.request(ctx, source, http.MethodGet, a.Key, a.Generation, a.ETag())
	if err != nil {
		return nil, err
	}
	got, err := contract.ReadArtifact(resp.Header)
	if err == nil && (!got.SameVersion(a) || resp.ContentLength != a.Size) {
		err = fmt.Errorf("%w: source bytes differ from vote", contract.ErrCorrupt)
	}
	if err != nil {
		_ = resp.Body.Close()
		return nil, err
	}
	return resp.Body, nil
}
