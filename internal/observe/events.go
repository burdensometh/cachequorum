package observe

import (
	"context"
	"sync"
	"time"
)

type Event struct {
	Seq        uint64    `json:"seq"`
	Time       time.Time `json:"time"`
	Kind       string    `json:"kind"`
	Key        string    `json:"key,omitempty"`
	Source     string    `json:"source,omitempty"`
	Outcome    string    `json:"outcome,omitempty"`
	Detail     string    `json:"detail,omitempty"`
	Generation uint64    `json:"generation,omitempty"`
	Revision   uint64    `json:"revision,omitempty"`
	Connection uint64    `json:"connection,omitempty"`
	DurationMS int64     `json:"duration_ms,omitempty"`
	Bytes      int64     `json:"bytes,omitempty"`
}
type Filter struct {
	Kind   string
	Key    string
	Source string
}

func (f Filter) Accept(e Event) bool {
	return (f.Kind == "" || f.Kind == e.Kind) && (f.Key == "" || f.Key == e.Key) && (f.Source == "" || f.Source == e.Source)
}

type EventPage struct {
	Items   []Event `json:"items"`
	Oldest  uint64  `json:"oldest"`
	Latest  uint64  `json:"latest"`
	Cursor  uint64  `json:"cursor"`
	Missing uint64  `json:"missing"`
}
type Events struct {
	mu      sync.Mutex
	ring    []Event
	next    uint64
	changed chan struct{}
}

func NewEvents(size int) *Events {
	return &Events{ring: make([]Event, max(size, 1)), next: 1, changed: make(chan struct{})}
}
func (e *Events) Add(item Event) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	id := e.next
	item.Seq = id
	if item.Time.IsZero() {
		item.Time = time.Now().UTC()
	}
	e.ring[(id-1)%uint64(len(e.ring))] = item
	e.next++
	close(e.changed)
	e.changed = make(chan struct{})
	return id
}
func (e *Events) page(after uint64, f Filter, limit int) (EventPage, <-chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	latest := e.next - 1
	oldest := max(1, e.next-min(uint64(len(e.ring)), latest))
	page := EventPage{Items: make([]Event, 0, min(limit, len(e.ring))), Oldest: oldest, Latest: latest, Cursor: after}
	if after >= latest {
		return page, e.changed
	}
	if after+1 < oldest {
		page.Missing = oldest - after - 1
	}
	for seq := max(oldest, after+1); seq <= latest; seq++ {
		page.Cursor = seq
		item := e.ring[(seq-1)%uint64(len(e.ring))]
		if f.Accept(item) {
			page.Items = append(page.Items, item)
			if len(page.Items) == limit {
				break
			}
		}
	}
	return page, e.changed
}
func (e *Events) Page(after uint64, f Filter, limit int) EventPage {
	p, _ := e.page(after, f, limit)
	return p
}
func (e *Events) Wait(ctx context.Context, after uint64, f Filter, limit int) EventPage {
	for {
		p, changed := e.page(after, f, limit)
		if p.Missing > 0 || len(p.Items) > 0 || ctx.Err() != nil {
			return p
		}
		after = p.Cursor
		select {
		case <-changed:
		case <-ctx.Done():
			return p
		}
	}
}
