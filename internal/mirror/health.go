package mirror

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"cachequorum/internal/contract"
)

type Health struct {
	Name     string `json:"mirror"`
	PID      int    `json:"pid"`
	Revision uint64 `json:"profile_revision"`
}

func (c *Client) Health(ctx context.Context, s Source) (Health, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.Address+"/control/health", nil)
	if err != nil {
		return Health{}, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return Health{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Health{}, fmt.Errorf("%w: mirror health returned %d", contract.ErrUnavailable, resp.StatusCode)
	}
	reader := &io.LimitedReader{R: resp.Body, N: 4097}
	dec := json.NewDecoder(reader)
	dec.DisallowUnknownFields()
	var result Health
	if err := dec.Decode(&result); err != nil {
		return Health{}, err
	}
	if err := contract.EndJSON(dec); err != nil {
		return Health{}, err
	}
	if reader.N == 0 || result.Name != s.Name || result.PID < 1 || result.Revision == 0 {
		return Health{}, fmt.Errorf("%w: mirror health identity", contract.ErrCorrupt)
	}
	return result, nil
}
