package disk

import (
	"context"
	"errors"
	"fmt"

	"cachequorum/internal/contract"
)

type Scrub struct {
	Prefix string
	After  string
	Limit  int
	Budget int64
}
type ScrubReport struct {
	Scanned   int         `json:"scanned"`
	Budget    int64       `json:"budget"`
	BytesRead int64       `json:"bytes_read"`
	Items     []Integrity `json:"items"`
	Next      string      `json:"next,omitempty"`
	Complete  bool        `json:"complete"`
}

func (o Scrub) Check() error {
	for _, key := range []string{o.Prefix, o.After} {
		if key != "" && contract.Key(key) != nil {
			return contract.ErrInvalid
		}
	}
	if o.Limit < 1 || o.Limit > 100 || o.Budget < 1 || o.Budget > 4*contract.MaxObject {
		return fmt.Errorf("%w: scrub limit or byte budget", contract.ErrInvalid)
	}
	return nil
}
func (s *Store) Scrub(ctx context.Context, o Scrub) (ScrubReport, error) {
	if err := o.Check(); err != nil {
		return ScrubReport{}, err
	}
	result := ScrubReport{Budget: o.Budget, Items: make([]Integrity, 0, o.Limit), Complete: true}
	page := s.Page(o.After, o.Prefix, o.Limit)
	last := o.After
	for _, entry := range page.Items {
		if ctx.Err() != nil {
			result.Complete = false
			result.Next = last
			return result, nil
		}
		v := entry.Current
		if entry.BodyPresent && v.Size > o.Budget-result.BytesRead && v.Size <= o.Budget {
			result.Complete = false
			result.Next = last
			return result, nil
		}
		item, err := s.scrubEntry(ctx, entry, o.Budget)
		if err != nil {
			return result, err
		}
		if item.Result == "interrupted" {
			result.Complete = false
			result.Next = last
			result.BytesRead += item.BytesRead
			return result, nil
		}
		result.BytesRead += item.BytesRead
		result.Items = append(result.Items, item)
		result.Scanned++
		last = entry.Key
	}
	result.Next = page.Next
	result.Complete = page.Next == ""
	return result, nil
}
func (s *Store) scrubEntry(ctx context.Context, entry Entry, budget int64) (Integrity, error) {
	v := entry.Current
	out := Integrity{Key: v.Key, Generation: v.Generation, Digest: v.Digest}
	if !entry.BodyPresent {
		out.Result = "missing"
		return out, nil
	}
	if v.Size > budget {
		out.Result = "larger-than-budget"
		return out, nil
	}
	item, err := s.Inspect(ctx, v.Key, v.Generation)
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		item.Result = "interrupted"
		return item, nil
	case errors.Is(err, contract.ErrMissing):
		out.Result = "retired-during-scan"
		return out, nil
	case errors.Is(err, contract.ErrCorrupt):
		out.Result = "corrupt"
		return out, nil
	}
	return item, err
}
