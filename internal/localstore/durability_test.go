package localstore

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
)

func TestTriggerFailureCannotAcknowledgeClaim(t *testing.T) {
	st, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if _, err := st.db.Exec("CREATE TRIGGER reject BEFORE INSERT ON objects WHEN NEW.kind='triggerclaim' BEGIN SELECT RAISE(ABORT, 'reject'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ClaimTrigger(t.Context(), "t", "key", time.Minute, true); err == nil || len(st.triggerClaims) != 0 {
		t.Fatalf("failed claim was visible: %v", err)
	}
}

func TestSessionKeySurvivesRestartAndDeletion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions.db")
	req := domain.CreateSessionRequest{TenantID: "local", IdempotencyKey: "first"}
	st, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	original, created, err := st.CreateSession(t.Context(), req)
	if err != nil || !created {
		t.Fatal(created, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	session, created, err := st.CreateSession(t.Context(), req)
	if err != nil || created || session.ID != original.ID {
		t.Fatal("session replay", created, err)
	}
	deleted := "DELETED"
	if _, err := st.UpdateSession(t.Context(), "local", session.ID, nil, &deleted); err != nil {
		t.Fatal(err)
	}
	next, created, err := st.CreateSession(t.Context(), req)
	if err != nil || !created || next.ID == "" || next.ID == original.ID {
		t.Fatal("stale session", created, err)
	}
}

func TestLocalDatabaseSafety(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "harness.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var v string
	if err := s.db.QueryRow("select sqlite_version()").Scan(&v); err != nil {
		t.Fatal(err)
	}
	t.Log("SQLite", v)
	for name, expected := range map[string]int{"foreign_keys": 1, "synchronous": 2} {
		var value int
		if err := s.db.QueryRow("PRAGMA " + name).Scan(&value); err != nil || value != expected {
			t.Errorf("%s=%d: %v", name, value, err)
		}
	}
}

func TestReadyIndexSurvivesReopenAndFailedCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "h.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			_ = s.Close()
		}
	}()
	ctx := t.Context()
	r, _, err := s.CreateRun(ctx, domain.CreateRunRequest{TenantID: "a", GoalRef: "x", GoalHash: "h"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-s.Wake():
		default:
			t.Fatal("missing durable wakeup")
		}
		if ids := s.RunnableRuns(); len(ids) != 1 || ids[0] != r.ID {
			t.Fatal(ids)
		}
		if i == 0 {
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s, err = Open(path)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := s.db.Exec("CREATE TRIGGER refuse BEFORE UPDATE ON objects BEGIN SELECT RAISE(ABORT,'denied'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ClaimStep(ctx, r.ID, "w", time.Minute); err == nil {
		t.Fatal("failed claim accepted")
	}
	if ids := s.RunnableRuns(); len(ids) != 1 || ids[0] != r.ID {
		t.Fatal(ids)
	}
	if _, err := s.db.Exec("DROP TRIGGER refuse"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimStep(ctx, r.ID, "w", time.Minute); err != nil {
		t.Fatal(err)
	}
	if len(s.RunnableRuns()) != 0 {
		t.Fatal("claimed run still ready")
	}
}

func TestHistoryReadFailuresAreNotCacheMisses(t *testing.T) {
	st, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	key := domain.KVKey{TenantID: "t", Scope: "run", OwnerID: "r", Name: "result"}
	st.saveKV(kvRec{Key: key, Version: 2, Data: []byte("current")})
	if _, err := st.KVDataAt(t.Context(), key, 1); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("older snapshot returned current value: %v", err)
	}
	if _, err := st.db.Exec("UPDATE objects SET data='{' WHERE kind='kvver'"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.KVDataAt(t.Context(), key, 2); err == nil || errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("corrupt version ignored: %v", err)
	}
}
