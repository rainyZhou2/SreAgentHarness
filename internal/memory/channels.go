package memory

import (
	"context"
	"fmt"
	"time"

	"go-sre-harness/internal/domain"
)

type CandidateChannel string

const (
	FullText   CandidateChannel = "fts"
	Vector     CandidateChannel = "vector"
	Dependency CandidateChannel = "graph"
	Reviewed   CandidateChannel = "reviewed"
)

type Coverage struct {
	Scanned   int    `json:"scanned"`
	Truncated bool   `json:"truncated,omitempty"`
	Degraded  string `json:"degraded,omitempty"`
}

func (q CandidateQuery) Eligible(ctx context.Context, m Memory, at time.Time) bool {
	if q.Channel == "" {
		return true
	}
	if domain.MemoryExcluded(ctx, m.ID) {
		return false
	}
	if ok, _ := m.Recallable(q.TenantID, q.Env, at); !ok {
		return false
	}
	switch q.Channel {
	case Reviewed:
		return m.Verification.SuccessCount > 0 && m.DecisionRef != "" && m.OutcomeRef != ""
	case Dependency:
		return m.Scope == "service"
	}
	return true
}

func (r *Retriever) candidates(ctx context.Context, q CandidateQuery, deps []string) ([]Candidate, map[CandidateChannel]Coverage, error) {
	out := []Candidate{}
	coverage := map[CandidateChannel]Coverage{}
	seen := map[string]int{}
	for _, ch := range []CandidateChannel{FullText, Vector, Dependency, Reviewed} {
		query := q
		query.Channel, query.Limit = ch, 100
		switch ch {
		case Vector:
			if !q.EmbeddingDescriptor.Matches(q.QueryEmbedding) {
				coverage[ch] = Coverage{Degraded: "embedding_unavailable"}
				continue
			}
		case Dependency:
			if len(deps) == 0 {
				continue
			}
			query.Services, query.Limit = deps, 50
		case Reviewed:
			query.Limit = 50
		}
		query.Coverage = &Coverage{}
		cs, err := r.Store.MemoryCandidates(ctx, query)
		if err != nil {
			return nil, nil, fmt.Errorf("memory channel %s: %w", ch, err)
		}
		coverage[ch] = *query.Coverage
		for _, c := range cs {
			if c.TenantID != q.TenantID {
				continue
			}
			if i, exists := seen[c.ID]; exists {
				if c.Version > out[i].Version {
					out[i] = c
				}
				continue
			}
			seen[c.ID] = len(out)
			out = append(out, c)
		}
	}
	return out, coverage, nil
}
