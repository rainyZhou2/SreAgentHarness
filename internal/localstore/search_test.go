package localstore

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"go-sre-harness/internal/memory"
)

func TestMemoryIndexTracksCommittedData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "h.db")
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if st != nil {
			st.Close()
		}
	}()
	hits := func(tenant string, terms []string) (map[string]bool, error) {
		ids := map[string]bool{}
		err := st.visitMemories(t.Context(), memoryMatches, func(rec memoryRec) bool { ids[rec.Mem.ID] = true; return true }, matchTerms(terms), tenant)
		return ids, err
	}
	update := func(text string) error {
		st.mu.Lock()
		defer st.mu.Unlock()
		return st.withStateTxLocked(t.Context(), func() error {
			st.saveMemory(memoryRec{Mem: memory.Memory{ID: "one", TenantID: "t", Title: text}})
			return nil
		})
	}
	if err := update("Redis replication"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.Exec("CREATE TRIGGER reject BEFORE INSERT ON objects WHEN NEW.kind='memory' BEGIN SELECT RAISE(ABORT,'deny');END"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		tenant, q string
		hit       bool
	}{{"t", "edis", true}, {"t", "replica", true}, {"other", "edis", false}, {"t", "***", false}} {
		ids, err := hits(tc.tenant, []string{tc.q})
		if err != nil || ids["one"] != tc.hit {
			t.Fatal(tc, err, ids)
		}
	}
	if err := update("failed"); err == nil {
		t.Fatal("refused update accepted")
	}
	if _, err := st.db.Exec("DROP TRIGGER reject"); err != nil {
		t.Fatal(err)
	}
	if err := update("系统稳定性"); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := hits("t", []string{"redis"})
	if err != nil || len(ids) != 0 {
		t.Fatal(err, ids)
	}
	ids, err = hits("t", []string{"稳定性"})
	if err != nil || !ids["one"] {
		t.Fatal(err, ids)
	}
}

func TestRecallBeforeCandidateCutoff(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "h.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	d := memory.LegacyEmbeddingDescriptor("test", 2)
	ctx := memory.WithAccessContext(t.Context(), memory.AccessContext{TenantID: "t", Subjects: []string{"role:viewer"}})
	err = s.withStateTxLocked(ctx, func() error {
		for _, id := range []string{"a", "b", "c", "d"} {
			m := memory.Memory{ID: id, TenantID: "t", Status: memory.Approved, Sensitivity: "public", Scope: "organization", Title: "other"}
			if id == "a" || id == "d" {
				m.Title = "系统稳定性"
			}
			rec := memoryRec{Mem: m, ACL: []memory.ACLGrant{{TenantID: "t", MemoryID: id, Subject: "role:viewer"}}}
			if id == "a" || id == "d" {
				rec.Embeddings = map[string][]float32{d.Key(): {1, 0}}
				rec.EmbeddingDescriptors = map[string]memory.EmbeddingDescriptor{d.Key(): d}
			}
			if id == "d" {
				rec.ACL = nil
			}
			s.saveMemory(rec)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []memory.CandidateQuery{
		{Text: "稳定"}, {Text: "unrelated", EmbeddingDescriptor: d, QueryEmbedding: []float32{1, 0}},
	} {
		q.Limit = 1
		q.TenantID = "t"
		got, err := s.MemoryCandidates(ctx, q)
		if err != nil || len(got) != 1 || got[0].ID != "a" {
			t.Fatalf("got %v err %v", got, err)
		}
	}
}

func TestRecallRollbackAndCancellation(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "h.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := memory.WithAccessContext(t.Context(), memory.AccessContext{TenantID: "t", Subjects: []string{"role:admin"}})
	write := func(text string) error {
		return s.withStateTxLocked(ctx, func() error {
			s.saveMemory(memoryRec{Mem: memory.Memory{ID: "id", TenantID: "t", Title: text, Scope: "organization", Status: memory.Approved, Sensitivity: "public"}})
			return nil
		})
	}
	if err := write("系统"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`CREATE TRIGGER reject_reindex BEFORE UPDATE ON memory_keys BEGIN SELECT RAISE(ABORT,'index failure');END`); err != nil {
		t.Fatal(err)
	}
	if err := write("changed"); err == nil {
		t.Fatal("ignored index failure")
	}
	got, err := s.MemoryCandidates(ctx, memory.CandidateQuery{TenantID: "t", Text: "系"})
	if err != nil || len(got) != 1 || got[0].FTSRank != 1 || got[0].Title != "系统" {
		t.Fatal(got, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := s.MemoryCandidates(cancelled, memory.CandidateQuery{TenantID: "t", Text: "系统"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
