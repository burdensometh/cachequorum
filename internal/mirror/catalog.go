package mirror

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"cachequorum/internal/contract"
)

const maxInventoryBytes = 256 << 10

func (c *Client) List(ctx context.Context, source Source, after string, limit int) (Listing, error) {
	params := url.Values{"after": []string{after}, "limit": []string{strconv.Itoa(limit)}}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, source.Address+"/control/inventory?"+params.Encode(), nil)
	if err != nil {
		return Listing{}, err
	}
	resp, err := c.http.Do(request)
	if err != nil {
		return Listing{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Listing{}, fmt.Errorf("%w: inventory from %s returned %d", contract.ErrUnavailable, source.Name, resp.StatusCode)
	}
	bound := &io.LimitedReader{R: resp.Body, N: maxInventoryBytes + 1}
	dec := json.NewDecoder(bound)
	dec.DisallowUnknownFields()
	var listing Listing
	if err := dec.Decode(&listing); err != nil {
		return Listing{}, fmt.Errorf("%w: %v", contract.ErrCorrupt, err)
	}
	if err := contract.EndJSON(dec); err != nil {
		return Listing{}, err
	}
	if bound.N == 0 || len(listing.Items) > limit {
		return Listing{}, fmt.Errorf("%w: oversized mirror listing", contract.ErrLimit)
	}
	for _, a := range listing.Items {
		if err := a.Check(); err != nil {
			return Listing{}, err
		}
		if a.Key <= after {
			return Listing{}, fmt.Errorf("%w: mirror listing is out of order", contract.ErrCorrupt)
		}
		after = a.Key
	}
	if listing.Next != "" && (len(listing.Items) != limit || listing.Next != after) {
		return Listing{}, fmt.Errorf("%w: mismatched mirror listing cursor", contract.ErrCorrupt)
	}
	return listing, nil
}
