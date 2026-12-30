package eventing

import (
	"slices"
	"strings"
	"time"
)

// AttachmentWindow is the Work's locked timeline at a single routing instant.
type AttachmentWindow struct {
	Limit, Attached int
	Notified        bool
}

func (w *AttachmentWindow) Next(ordered bool) (attach, notify bool) {
	if ordered || w.Attached < w.Limit {
		w.Attached++
		return true, false
	}
	notify = !w.Notified
	w.Notified = true
	return false, notify
}

type StormSample struct {
	Source, RuleVersion, EpisodeID, Severity, InboxID string
	OccurredAt                                        time.Time
}

type Storm struct {
	Source      string    `json:"source"`
	RuleVersion string    `json:"rule_version"`
	EpisodeID   string    `json:"episode_id"`
	Severity    string    `json:"highest_severity"`
	Count       int64     `json:"count"`
	FirstAt     time.Time `json:"first_at"`
	LastAt      time.Time `json:"last_at"`
	Samples     []string  `json:"sample_inbox_ids"`
}

func severityRank(level string) int {
	switch strings.ToLower(level) {
	case "critical":
		return 3
	case "warning":
		return 2
	case "info":
		return 1
	default:
		return 0
	}
}

// Merge returns true when the new occurrence must reach the Work even during a storm.
func (s StormSample) Merge(previous *Storm) (*Storm, bool) {
	if previous == nil || previous.Source != s.Source || previous.RuleVersion != s.RuleVersion || previous.EpisodeID != s.EpisodeID ||
		s.OccurredAt.Sub(previous.FirstAt) >= time.Minute || previous.LastAt.Sub(s.OccurredAt) >= time.Minute ||
		severityRank(s.Severity) > severityRank(previous.Severity) || s.Severity != previous.Severity && severityRank(s.Severity) == 0 {
		return &Storm{Source: s.Source, RuleVersion: s.RuleVersion, EpisodeID: s.EpisodeID, Severity: s.Severity, Count: 1, FirstAt: s.OccurredAt, LastAt: s.OccurredAt, Samples: []string{s.InboxID}}, true
	}
	result := *previous
	result.Count++
	if s.OccurredAt.Before(result.FirstAt) {
		result.FirstAt = s.OccurredAt
	}
	if s.OccurredAt.After(result.LastAt) {
		result.LastAt = s.OccurredAt
	}
	if len(result.Samples) < 4 {
		result.Samples = append(slices.Clone(result.Samples), s.InboxID)
	}
	return &result, false
}
