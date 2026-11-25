package observe

import (
	"sort"
	"sync"
	"time"
)

var buckets = [...]int64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000}

type histogram struct {
	Count   uint64
	SumMS   uint64
	MaxMS   int64
	Buckets [len(buckets) + 1]uint64
}
type Bucket struct {
	UpperMS int64  `json:"upper_ms"`
	Count   uint64 `json:"count"`
}
type Latency struct {
	Count   uint64   `json:"count"`
	SumMS   uint64   `json:"sum_ms"`
	MaxMS   int64    `json:"max_ms"`
	Buckets []Bucket `json:"buckets"`
}

func (h *histogram) add(elapsed time.Duration) {
	ms := max(0, elapsed.Milliseconds())
	h.Count++
	h.SumMS += uint64(ms)
	h.MaxMS = max(h.MaxMS, ms)
	i := sort.Search(len(buckets), func(i int) bool { return buckets[i] >= ms })
	h.Buckets[i]++
}
func (h histogram) snapshot() Latency {
	out := Latency{Count: h.Count, MaxMS: h.MaxMS, SumMS: h.SumMS, Buckets: make([]Bucket, 0, len(h.Buckets))}
	var count uint64
	for i, upper := range buckets {
		count += h.Buckets[i]
		out.Buckets = append(out.Buckets, Bucket{UpperMS: upper, Count: count})
	}
	out.Buckets = append(out.Buckets, Bucket{UpperMS: -1, Count: h.Count})
	return out
}

type sample struct {
	count   uint64
	bytes   int64
	latency histogram
}
type dimension struct {
	group   string
	name    string
	outcome string
}
type Metrics struct {
	mu     sync.Mutex
	since  time.Time
	groups map[dimension]*sample
}
type Series struct {
	Group   string  `json:"group"`
	Name    string  `json:"name"`
	Outcome string  `json:"outcome"`
	Count   uint64  `json:"count"`
	Bytes   int64   `json:"bytes"`
	Latency Latency `json:"latency"`
}
type MetricSnapshot struct {
	Since  time.Time `json:"since"`
	At     time.Time `json:"at"`
	Series []Series  `json:"series"`
}

func NewMetrics() *Metrics {
	return &Metrics{since: time.Now().UTC(), groups: make(map[dimension]*sample)}
}
func (m *Metrics) Add(group, name, outcome string, elapsed time.Duration, n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := dimension{group, name, outcome}
	s := m.groups[id]
	if s == nil {
		s = &sample{}
		m.groups[id] = s
	}
	s.count++
	s.bytes += max(0, n)
	s.latency.add(elapsed)
}
func (m *Metrics) Snapshot(group string) MetricSnapshot {
	m.mu.Lock()
	at := time.Now().UTC()
	since := m.since
	items := make([]Series, 0, len(m.groups))
	for id, s := range m.groups {
		if group == "" || id.group == group {
			items = append(items, Series{Group: id.group, Name: id.name, Outcome: id.outcome, Count: s.count, Bytes: s.bytes, Latency: s.latency.snapshot()})
		}
	}
	m.mu.Unlock()
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a.Group != b.Group {
			return a.Group < b.Group
		}
		if a.Name != b.Name {
			return a.Name < b.Name
		}
		return a.Outcome < b.Outcome
	})
	return MetricSnapshot{Since: since, At: at, Series: items}
}
