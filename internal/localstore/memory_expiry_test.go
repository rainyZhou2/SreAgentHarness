package localstore

import (
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/memory"
)

func TestExpiredMemoryAndAuditAreAtomic(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "memory.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	at := time.Now().UTC()
	past := at.Add(-time.Hour)
	s.mu.Lock()
	err = s.withStateTxLocked(ctx, func() error {
		for _, status := range []string{memory.Verified, memory.Approved, memory.Revoked} {
			s.saveMemory(memoryRec{Mem: memory.Memory{ID: status, TenantID: "t", Status: status, ExpiresAt: &past}})
		}
		return nil
	})
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("CREATE TRIGGER reject_expiry BEFORE INSERT ON objects WHEN NEW.kind='memory_audit' BEGIN SELECT RAISE(ABORT,'reject'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ExpireMemories(ctx, at, 1); err == nil {
		t.Fatal("ignored failed audit")
	}
	if s.memories[memory.Verified].Mem.Status != memory.Verified || s.memories[memory.Approved].Mem.Status != memory.Approved {
		t.Fatal("published failed expiry")
	}
	if _, err = s.db.Exec("DROP TRIGGER reject_expiry"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int64{1, 1, 0} {
		if n, err := s.ExpireMemories(ctx, at, 1); err != nil || n != want {
			t.Fatal(n, err)
		}
	}
	var count int
	if err = s.db.QueryRow("SELECT count(*) FROM objects WHERE kind='memory_audit'").Scan(&count); err != nil || count != 2 || s.memories[memory.Revoked].Mem.Status != memory.Revoked {
		t.Fatal(count, err)
	}
}
