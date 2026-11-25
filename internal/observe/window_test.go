package observe

import "testing"

func TestWindowSeparatesLossFromUnmatchedEvents(t *testing.T) {
	e := NewEvents(3)
	e.Add(Event{Key: "hot", Kind: "read", Bytes: 60})
	e.Add(Event{Key: "hot", Kind: "read", Bytes: 90})
	e.Add(Event{Key: "unrelated", Kind: "read", Bytes: 1000})
	e.Add(Event{Key: "hot", Kind: "read", Bytes: 120})
	e.Add(Event{Key: "hot", Kind: "read", Bytes: 17})
	first := e.Summarize(0, 5, 2, WindowFilter{Prefix: "hot"})
	if first.Lost != 2 || first.Through != 4 || !first.HasMore || first.Matched != 1 || first.Rows[0].Bytes != 120 {
		t.Fatalf("first page: %+v", first)
	}
	last := e.Summarize(first.Through, 5, 2, WindowFilter{Prefix: "hot"})
	if last.HasMore || last.Lost != 0 || last.Through != 5 || last.Matched != 1 || last.Rows[0].Bytes != 17 {
		t.Fatalf("second page: %+v", last)
	}
}
