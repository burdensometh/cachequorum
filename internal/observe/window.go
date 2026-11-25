package observe

import (
	"sort"
	"time"
)

type WindowFilter struct {
	Prefix string
	Kind   string
	Source string
}
type WindowRow struct {
	Kind    string  `json:"kind"`
	Source  string  `json:"source,omitempty"`
	Outcome string  `json:"outcome,omitempty"`
	Samples uint64  `json:"samples"`
	Bytes   int64   `json:"bytes"`
	Latency Latency `json:"latency"`
}
type Window struct {
	After     uint64      `json:"after"`
	Through   uint64      `json:"through"`
	Latest    uint64      `json:"latest"`
	FirstTime *time.Time  `json:"first_time,omitempty"`
	LastTime  *time.Time  `json:"last_time,omitempty"`
	Events    uint64      `json:"events"`
	Matched   uint64      `json:"matched"`
	Lost      uint64      `json:"lost"`
	HasMore   bool        `json:"has_more"`
	Rows      []WindowRow `json:"rows"`
}

func (f WindowFilter) accepts(event Event) bool {
	if f.Source != "" && f.Source != event.Source || f.Kind != "" && f.Kind != event.Kind {
		return false
	}
	return len(event.Key) >= len(f.Prefix) && event.Key[:len(f.Prefix)] == f.Prefix
}
func (e *Events) readWindow(after, through uint64, limit int) ([]Event, Window) {
	e.mu.Lock()
	defer e.mu.Unlock()
	latest := e.next - 1
	retained := min(latest, uint64(len(e.ring)))
	first := e.next - retained
	stop := latest
	if through != 0 {
		stop = min(through, stop)
	}
	w := Window{After: after, Latest: latest, Through: after}
	if after >= stop {
		return nil, w
	}
	if start := after + 1; start < first {
		w.Lost = min(stop, first-1) - after
		w.Through = after + w.Lost
	}
	size := min(stop-w.Through, uint64(limit))
	batch := make([]Event, int(size))
	for i := range batch {
		batch[i] = e.ring[(w.Through+uint64(i))%uint64(len(e.ring))]
	}
	w.Through += size
	w.HasMore = w.Through < stop
	return batch, w
}
func (e *Events) Summarize(after, through uint64, limit int, f WindowFilter) Window {
	batch, w := e.readWindow(after, through, limit)
	w.Events = uint64(len(batch))
	groups := make(map[dimension]*sample)
	for _, event := range batch {
		if !f.accepts(event) {
			continue
		}
		if w.FirstTime == nil || event.Time.Before(*w.FirstTime) {
			at := event.Time
			w.FirstTime = &at
		}
		if w.LastTime == nil || event.Time.After(*w.LastTime) {
			at := event.Time
			w.LastTime = &at
		}
		w.Matched++
		label := dimension{group: event.Kind, name: event.Source, outcome: event.Outcome}
		current := groups[label]
		if current == nil {
			current = &sample{}
			groups[label] = current
		}
		current.count++
		current.bytes += event.Bytes
		current.latency.add(time.Duration(event.DurationMS) * time.Millisecond)
	}
	w.Rows = make([]WindowRow, 0, len(groups))
	for label, s := range groups {
		w.Rows = append(w.Rows, WindowRow{Kind: label.group, Source: label.name, Outcome: label.outcome,
			Samples: s.count, Bytes: s.bytes, Latency: s.latency.snapshot()})
	}
	sort.Slice(w.Rows, func(i, j int) bool {
		a, b := w.Rows[i], w.Rows[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.Source != b.Source {
			return a.Source < b.Source
		}
		return a.Outcome < b.Outcome
	})
	return w
}
