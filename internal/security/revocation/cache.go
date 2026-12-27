package revocation

import (
	"context"
	"sync"
	"time"

	"go-sre-harness/internal/security"
)

const cacheTTL = 5 * time.Second
const maxCachedQueries = 4096

type cacheEntry struct {
	query     Query
	stamps    []security.RevocationStamp
	expiresAt time.Time
}

type Cache struct {
	store      Store
	now        func() time.Time
	mu         sync.RWMutex
	items      map[Query]cacheEntry
	generation uint64
}

func NewCache(store Store, now func() time.Time) *Cache {
	if now == nil {
		now = time.Now
	}
	return &Cache{store: store, now: now, items: map[Query]cacheEntry{}}
}

func (c *Cache) Stamps(ctx context.Context, query Query) ([]security.RevocationStamp, error) {
	now := c.now()
	c.mu.RLock()
	generation := c.generation
	entry, ok := c.items[query]
	valid := ok && now.Before(entry.expiresAt)
	c.mu.RUnlock()
	if valid {
		return cloneStamps(entry.stamps), nil
	}
	stamps, err := c.store.Stamps(ctx, query)
	if err != nil {
		return nil, err
	}
	entry = cacheEntry{query: query, stamps: cloneStamps(stamps), expiresAt: now.Add(cacheTTL)}
	c.mu.Lock()
	// An in-flight read must not resurrect a cached allow after invalidation.
	if generation == c.generation {
		if len(c.items) >= maxCachedQueries {
			clear(c.items)
		}
		c.items[query] = entry
	}
	c.mu.Unlock()
	return cloneStamps(stamps), nil
}

func (c *Cache) Invalidate(tenantID, scopeID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	for key, entry := range c.items {
		query := entry.query
		if query.TenantID == tenantID && (scopeID == tenantID || query.Subject == scopeID || query.WorkID == scopeID || query.RunID == scopeID) {
			delete(c.items, key)
		}
	}
}

func cloneStamps(in []security.RevocationStamp) []security.RevocationStamp {
	return append([]security.RevocationStamp(nil), in...)
}
