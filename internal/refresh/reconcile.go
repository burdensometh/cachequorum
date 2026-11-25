package refresh

import (
	"context"
	"sort"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/mirror"
	"cachequorum/internal/observe"
)

type CursorSource struct {
	Name        string `json:"name"`
	Outcome     string `json:"outcome"`
	SeenThrough string `json:"seen_through,omitempty"`
	More        bool   `json:"more"`
}
type Evidence struct {
	Mirror   string             `json:"mirror"`
	Status   string             `json:"status"`
	Artifact *contract.Artifact `json:"artifact,omitempty"`
}
type Reconciliation struct {
	Key         string            `json:"key"`
	Current     *contract.Version `json:"current,omitempty"`
	OriginState string            `json:"origin_state"`
	Mirrors     []Evidence        `json:"mirrors"`
}
type CatalogReport struct {
	At       time.Time        `json:"at"`
	Rows     []Reconciliation `json:"rows"`
	Sources  []CursorSource   `json:"sources"`
	Complete bool             `json:"complete"`
	Next     string           `json:"next,omitempty"`
}
type mirrorPage struct {
	name string
	page mirror.Listing
	err  error
}
type cursor struct {
	page mirrorPage
	pos  int
}

func (c *cursor) evidence(key string) Evidence {
	if c.page.err != nil {
		return Evidence{Mirror: c.page.name, Status: "unobserved"}
	}
	items := c.page.page.Items
	for c.pos < len(items) && items[c.pos].Key < key {
		c.pos++
	}
	if c.pos < len(items) && items[c.pos].Key == key {
		a := items[c.pos]
		return Evidence{Mirror: c.page.name, Status: "present", Artifact: &a}
	}
	if c.pos == len(items) && c.page.page.Next != "" {
		return Evidence{Mirror: c.page.name, Status: "unobserved"}
	}
	return Evidence{Mirror: c.page.name, Status: "absent"}
}
func summarizeMirrors(mirrors []Evidence) string {
	present, absent := 0, 0
	var first *contract.Artifact
	disputed, differentGen := false, false
	seen := make(map[uint64]contract.Artifact)
	for _, e := range mirrors {
		if e.Status == "absent" {
			absent++
		}
		if e.Artifact == nil {
			continue
		}
		present++
		a := *e.Artifact
		if first == nil {
			first = e.Artifact
		}
		if a.Generation != first.Generation {
			differentGen = true
		}
		if other, ok := seen[a.Generation]; ok && !a.SameVersion(other) {
			disputed = true
		}
		seen[a.Generation] = a
	}
	switch {
	case disputed:
		return "digest-divergence"
	case differentGen:
		return "generation-divergence"
	case present+absent < len(mirrors):
		return "incomplete"
	case present == 0:
		return "absent"
	case absent > 0:
		return "partial"
	default:
		return "aligned"
	}
}
func (e *Engine) readPages(ctx context.Context, after string, limit int) []mirrorPage {
	result := make(chan mirrorPage, len(e.sources))
	for _, origin := range e.sources {
		go func(source mirror.Source) {
			start := time.Now()
			listing, err := e.client.List(ctx, source, after, limit)
			e.metrics.Add("origin-inventory", source.Name, classify(err), time.Since(start), 0)
			result <- mirrorPage{name: source.Name, page: listing, err: err}
		}(origin)
	}
	pages := make([]mirrorPage, 0, len(e.sources))
	for range e.sources {
		pages = append(pages, <-result)
	}
	sort.Slice(pages, func(i, j int) bool { return pages[i].name < pages[j].name })
	return pages
}
func (e *Engine) Reconcile(ctx context.Context, after string, limit int) CatalogReport {
	at := time.Now()
	pages := e.readPages(ctx, after, limit)
	local := e.store.Page(after, "", limit)
	keys := make(map[string]struct{})
	for _, k := range local.Items {
		keys[k.Key] = struct{}{}
	}
	report := CatalogReport{At: at.UTC(), Sources: make([]CursorSource, 0, len(pages)), Complete: true}
	more := local.Next != ""
	cursors := make([]cursor, 0, len(pages))
	for _, p := range pages {
		c := CursorSource{Name: p.name, Outcome: classify(p.err), More: p.page.Next != ""}
		for _, a := range p.page.Items {
			keys[a.Key] = struct{}{}
			c.SeenThrough = a.Key
		}
		report.Complete = report.Complete && p.err == nil
		more = more || c.More
		report.Sources = append(report.Sources, c)
		cursors = append(cursors, cursor{page: p})
	}
	sorted := make([]string, 0, len(keys))
	for key := range keys {
		sorted = append(sorted, key)
	}
	sort.Strings(sorted)
	if len(sorted) > limit {
		more = true
		sorted = sorted[:limit]
	}
	report.Rows = make([]Reconciliation, 0, len(sorted))
	for _, key := range sorted {
		row := Reconciliation{Key: key, Mirrors: make([]Evidence, 0, len(pages))}
		if v, ok := e.store.Current(key); ok {
			row.Current = &v
		}
		for i := range cursors {
			row.Mirrors = append(row.Mirrors, cursors[i].evidence(key))
		}
		row.OriginState = summarizeMirrors(row.Mirrors)
		report.Rows = append(report.Rows, row)
	}
	if more && len(sorted) > 0 && report.Complete {
		report.Next = sorted[len(sorted)-1]
	}
	e.events.Add(observe.Event{Kind: "inventory", Outcome: map[bool]string{true: "ok", false: "partial"}[report.Complete],
		DurationMS: time.Since(at).Milliseconds()})
	return report
}
