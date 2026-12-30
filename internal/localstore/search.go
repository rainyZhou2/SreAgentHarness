package localstore

import (
	"container/heap"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"go-sre-harness/internal/memory"
)

func migrateRecall(ctx context.Context, tx *sql.Tx, _ string) error {
	if _, err := tx.ExecContext(ctx, `
 DROP TRIGGER IF EXISTS index_memory_insert;
 DROP TRIGGER IF EXISTS index_memory_update;
 DROP TRIGGER IF EXISTS index_memory_delete;
 DROP TABLE IF EXISTS memory_search;
 DROP TABLE IF EXISTS memory_keys;
 CREATE TABLE memory_keys(rowid INTEGER PRIMARY KEY,id TEXT NOT NULL UNIQUE,tenant TEXT NOT NULL,updated TEXT NOT NULL,embedded INTEGER NOT NULL,
 scope TEXT NOT NULL,owner TEXT NOT NULL,subject TEXT NOT NULL,content_hash TEXT NOT NULL);
 CREATE INDEX memory_by_content ON memory_keys(tenant,scope,owner,content_hash);
 CREATE INDEX memory_by_subject ON memory_keys(tenant,scope,owner,subject,updated DESC,id DESC);
 CREATE INDEX memory_recent ON memory_keys(tenant,updated DESC,id DESC);
 CREATE INDEX memory_vectors ON memory_keys(tenant,id) WHERE embedded=1;
 CREATE VIRTUAL TABLE memory_search USING fts5(body, tokenize='trigram case_sensitive 1', content='',contentless_delete=1);
 CREATE TRIGGER index_memory_delete AFTER DELETE ON objects WHEN old.kind='memory' BEGIN
 DELETE FROM memory_search WHERE rowid=(SELECT rowid FROM memory_keys WHERE id=old.id);
 DELETE FROM memory_keys WHERE id=old.id;
 END;`); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT id,parent,data FROM objects WHERE kind='memory'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, tenant string
		var raw []byte
		if err := rows.Scan(&id, &tenant, &raw); err != nil {
			return err
		}
		var rec memoryRec
		if err := json.Unmarshal(raw, &rec); err != nil {
			return err
		}
		if rec.Mem.ID != id || (tenant != "" && rec.Mem.TenantID != tenant) {
			return errors.New("inconsistent memory identity")
		}
		if err := indexMemory(ctx, tx, rec); err != nil {
			return err
		}
	}
	return rows.Err()
}

// Boundary markers give even one rune a trigram. Recheck the original text
// before ranking because input can itself contain a marker.
func searchText(text string) string {
	var b strings.Builder
	b.Grow(len(text)*2 + 1)
	b.WriteByte(1)
	for _, r := range strings.ToLower(text) {
		if r == 0 {
			r = 1
		}
		b.WriteRune(r)
		b.WriteByte(1)
	}
	return b.String()
}

func memoryText(m memory.Memory) string { return m.Title + "\n" + m.Content + "\n" + m.Subject }

func indexMemory(ctx context.Context, tx *sql.Tx, rec memoryRec) error {
	m := rec.Mem
	var row int64
	err := tx.QueryRowContext(ctx, `INSERT INTO memory_keys(id,tenant,updated,embedded,scope,owner,subject,content_hash) VALUES(?,?,?,?,?,?,?,?)
 ON CONFLICT(id) DO UPDATE SET tenant=excluded.tenant,updated=excluded.updated,embedded=excluded.embedded,
 scope=excluded.scope,owner=excluded.owner,subject=excluded.subject,content_hash=excluded.content_hash RETURNING rowid`, m.ID, m.TenantID, m.UpdatedAt.UTC().Format(sqliteTimestamp), len(rec.Embeddings) > 0, m.Scope, m.ScopeID, m.Subject, m.ContentHash).Scan(&row)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT OR REPLACE INTO memory_search(rowid,body) VALUES(?,?)`, row, searchText(memoryText(m)))
	return err
}

func matchTerms(terms []string) string {
	queries := make([]string, 0, len(terms))
	for _, term := range terms {
		if term == "" {
			continue
		}
		queries = append(queries, `"`+strings.ReplaceAll(searchText(term), `"`, `""`)+`"`)
	}
	return strings.Join(queries, " OR ")
}

const recallScanLimit = 10000

const memoryMatches = `SELECT k.id FROM memory_search JOIN memory_keys k ON memory_search.rowid=k.rowid WHERE memory_search MATCH ? AND k.tenant=?`
const recallMatches = memoryMatches + ` ORDER BY k.updated DESC,k.id DESC LIMIT ?`

func (s *Store) visitMemories(ctx context.Context, query string, visit func(memoryRec) bool, args ...any) error {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		rec, ok := s.memories[id]
		if !ok {
			return errors.New("missing indexed memory")
		}
		if !visit(rec) {
			return rows.Close()
		}
	}
	return rows.Err()
}

const memoriesBySubject = `SELECT id FROM memory_keys WHERE tenant=? AND scope=? AND owner=? AND subject=? ORDER BY updated DESC,id DESC`

func (s *Store) sameContent(ctx context.Context, tenant, scope, owner, hash, exclude string) (memoryRec, bool, error) {
	var duplicate memoryRec
	err := s.visitMemories(ctx, `SELECT id FROM memory_keys WHERE tenant=? AND scope=? AND owner=? AND content_hash=?`, func(rec memoryRec) bool {
		if rec.Mem.ID == exclude || rec.Mem.Status == memory.Revoked || rec.Mem.Status == memory.Superseded {
			return true
		}
		duplicate = rec
		return false
	}, tenant, scope, owner, hash)
	return duplicate, duplicate.Mem.ID != "", err
}

type recallHit struct {
	id      string
	score   float64
	updated time.Time
}

type recallHeap []recallHit

func (h recallHeap) Len() int { return len(h) }
func (h recallHeap) Less(i, j int) bool {
	if h[i].score != h[j].score {
		return h[i].score < h[j].score
	}
	if !h[i].updated.Equal(h[j].updated) {
		return h[i].updated.Before(h[j].updated)
	}
	return h[i].id < h[j].id
}

func (h recallHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *recallHeap) Push(x any)   { *h = append(*h, x.(recallHit)) }
func (h *recallHeap) Pop() any     { v := (*h)[len(*h)-1]; *h = (*h)[:len(*h)-1]; return v }
func (h *recallHeap) offer(m memory.Memory, score float64, limit int) {
	hit := recallHit{m.ID, score, m.UpdatedAt}
	if len(*h) < limit {
		heap.Push(h, hit)
		return
	}
	if (recallHeap{(*h)[0], hit}).Less(0, 1) {
		(*h)[0] = hit
		heap.Fix(h, 0)
	}
}

func (s *Store) recall(ctx context.Context, q memory.CandidateQuery, eligible func(memoryRec) bool, candidate func(memoryRec) memory.Candidate) ([]memory.Candidate, error) {
	terms := uniqueTerms(memory.Tokenize(q.Text), 32)
	lexical := func(m memory.Memory) float64 {
		if len(terms) == 0 {
			return 0
		}
		hay := strings.ToLower(memoryText(m))
		var rank float64
		for _, term := range terms {
			if strings.Contains(hay, term) {
				rank++
			}
		}
		return rank
	}
	var words, vectors recallHeap
	scanned := 0
	visit := func() bool {
		if scanned >= recallScanLimit {
			if q.Coverage != nil {
				q.Coverage.Truncated = true
			}
			return false
		}
		scanned++
		if q.Coverage != nil {
			q.Coverage.Scanned++
		}
		return true
	}
	if len(terms) > 0 && (q.Channel == "" || q.Channel == memory.FullText) {
		err := s.visitMemories(ctx, recallMatches, func(rec memoryRec) bool {
			if !visit() {
				return false
			}
			if eligible(rec) {
				if score := lexical(rec.Mem); score > 0 {
					words.offer(rec.Mem, score, q.Limit)
				}
			}
			return true
		}, matchTerms(terms), q.TenantID, recallScanLimit+1)
		if err != nil {
			return nil, err
		}
	}
	if (q.Channel == "" || q.Channel == memory.Vector) && q.EmbeddingDescriptor.Matches(q.QueryEmbedding) {
		err := s.visitMemories(ctx, "SELECT id FROM memory_keys WHERE tenant=? AND embedded=1", func(rec memoryRec) bool {
			if !visit() {
				return false
			}
			if eligible(rec) {
				c := candidate(rec)
				if c.EmbeddingDescriptor.Comparable(q.EmbeddingDescriptor) && c.EmbeddingDescriptor.Matches(c.Embedding) {
					if score := memory.Cosine(q.QueryEmbedding, c.Embedding); score > 0.05 {
						vectors.offer(c.Memory, score, q.Limit)
					}
				}
			}
			return true
		}, q.TenantID)
		if err != nil {
			return nil, err
		}
	}
	sort.Sort(sort.Reverse(words))
	sort.Sort(sort.Reverse(vectors))
	var out []memory.Candidate
	seen := map[string]bool{}
	add := func(rec memoryRec) {
		if !seen[rec.Mem.ID] && len(out) < q.Limit {
			c := candidate(rec)
			c.FTSRank = lexical(c.Memory)
			out = append(out, c)
			seen[c.ID] = true
		}
	}
	for i := 0; i < max(len(words), len(vectors)) && len(out) < q.Limit; i++ {
		if i < len(words) {
			add(s.memories[words[i].id])
		}
		if i < len(vectors) {
			add(s.memories[vectors[i].id])
		}
	}
	if len(out) < q.Limit && q.Channel != memory.FullText && q.Channel != memory.Vector {
		err := s.visitMemories(ctx, "SELECT id FROM memory_keys WHERE tenant=? ORDER BY updated DESC,id DESC", func(rec memoryRec) bool {
			if !visit() {
				return false
			}
			if eligible(rec) {
				add(rec)
			}
			return len(out) < q.Limit
		}, q.TenantID)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
