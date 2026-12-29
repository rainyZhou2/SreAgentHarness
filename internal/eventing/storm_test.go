package eventing

import (
	"testing"
	"time"
)

func TestStormBoundaries(t *testing.T) {
	at := time.Unix(0, 0).UTC()
	sample := StormSample{Source: "am", RuleVersion: "v1", EpisodeID: "episode", Severity: "warning", OccurredAt: at, InboxID: "i"}
	first, ordered := sample.Merge(nil)
	if !ordered || first.Count != 1 {
		t.Fatal("first occurrence must be visible")
	}
	second := sample
	second.InboxID = "ii"
	second.OccurredAt = at.Add(-time.Second)
	merged, ordered := second.Merge(first)
	if ordered || merged.Count != 2 || merged.FirstAt != second.OccurredAt || merged.LastAt != sample.OccurredAt || first.Count != 1 {
		t.Fatalf("merged=%+v", merged)
	}
	for _, change := range []func(*StormSample){
		func(s *StormSample) { s.Source = "other" }, func(s *StormSample) { s.RuleVersion = "v2" }, func(s *StormSample) { s.EpisodeID = "next" }, func(s *StormSample) { s.Severity = "critical" }, func(s *StormSample) { s.OccurredAt = at.Add(2 * time.Minute) },
	} {
		next := sample
		change(&next)
		got, ordered := next.Merge(merged)
		if !ordered || got.Count != 1 {
			t.Fatalf("merged across boundary %+v", next)
		}
	}
}
