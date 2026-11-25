package refresh

import (
	"context"
	"sort"
	"time"

	"cachequorum/internal/mirror"
)

type Dependency struct {
	Source        mirror.Source  `json:"source"`
	Health        *mirror.Health `json:"health,omitempty"`
	Outcome       string         `json:"outcome"`
	ElapsedMS     int64          `json:"elapsed_ms"`
	SharedProcess bool           `json:"shared_process"`
}

func (e *Engine) Dependencies(ctx context.Context) []Dependency {
	results := make(chan Dependency, len(e.sources))
	for _, source := range e.sources {
		go func(s mirror.Source) {
			start := time.Now()
			health, err := e.client.Health(ctx, s)
			result := Dependency{Source: s, Outcome: classify(err), ElapsedMS: time.Since(start).Milliseconds()}
			if err == nil {
				result.Health = &health
			}
			e.metrics.Add("origin-health", s.Name, result.Outcome, time.Since(start), 0)
			results <- result
		}(source)
	}
	dependencies := make([]Dependency, 0, len(e.sources))
	counts := make(map[int]int)
	for range e.sources {
		result := <-results
		if result.Health != nil {
			counts[result.Health.PID]++
		}
		dependencies = append(dependencies, result)
	}
	for i := range dependencies {
		d := &dependencies[i]
		if d.Health != nil {
			d.SharedProcess = counts[d.Health.PID] > 1
		}
	}
	sort.Slice(dependencies, func(i, j int) bool { return dependencies[i].Source.Name < dependencies[j].Source.Name })
	return dependencies
}
