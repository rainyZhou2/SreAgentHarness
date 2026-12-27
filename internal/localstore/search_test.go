package localstore

import (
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
		ids, err := st.searchMemory(t.Context(), tc.tenant, []string{tc.q})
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
	ids, err := st.searchMemory(t.Context(), "t", []string{"redis"})
	if err != nil || len(ids) != 0 {
		t.Fatal(err, ids)
	}
	ids, err = st.searchMemory(t.Context(), "t", []string{"稳定性"})
	if err != nil || !ids["one"] {
		t.Fatal(err, ids)
	}
}
