// Package wire adapts the memory stores (PostgreSQL and the local SQLite
// store, which share the memory API) to curate.Memories. It lives apart from
// package curate because the stores import curate for its proposal type.
package wire

import (
	"context"
	"time"

	"go-sre-harness/internal/curate"
	"go-sre-harness/internal/memory"
	contracts "go-sre-harness/internal/store"
)

// MemoryStore is what both stores provide.
type MemoryStore interface {
	ListMemories(ctx context.Context, tenantID string, f contracts.MemoryFilter) ([]memory.Memory, error)
	GetMemory(ctx context.Context, tenantID, id string) (memory.Memory, error)
	TransitionMemory(ctx context.Context, tenantID, id, from, to, actor, reason string) (memory.Memory, error)
	MemoryLastHits(ctx context.Context, tenantID string, ids []string) (map[string]time.Time, error)
}

type adapter struct{ MemoryStore }

// Memories wraps a store for the curator.
func Memories(s MemoryStore) curate.Memories { return adapter{s} }

func (a adapter) ActiveMemories(ctx context.Context, tenantID string, limit int) ([]memory.Memory, error) {
	var out []memory.Memory
	for _, status := range []string{memory.Verified, memory.Approved} {
		items, err := a.ListMemories(ctx, tenantID, contracts.MemoryFilter{Status: status, Limit: limit})
		if err != nil {
			return nil, err
		}
		out = append(out, items...)
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}
