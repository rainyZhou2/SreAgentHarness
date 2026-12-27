package localstore

import (
	"errors"
	"path/filepath"
	"testing"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/memory"
	contracts "go-sre-harness/internal/store"
)

func TestHistoryPages(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "h.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := memory.WithAccessContext(t.Context(), memory.AccessContext{TenantID: "t", Subjects: []string{"role:admin"}})
	owner := "alice"
	stamp := now()
	err = s.withStateTxLocked(ctx, func() error {
		for _, id := range []string{"a", "b", "c"} {
			s.saveRun(domain.Run{ID: id, TenantID: "t", Status: domain.RunFailed, CreatedAt: stamp, InitiatorType: "user", InitiatorID: &owner})
			s.saveMemory(memoryRec{Mem: memory.Memory{ID: id, TenantID: "t", Title: "系统稳定", UpdatedAt: stamp}})
			s.saveSession(domain.Session{ID: id, TenantID: "t", CreatedBy: owner, Status: "ACTIVE", CreatedAt: stamp})
		}
		s.saveTurn(domain.Turn{ID: "first", SessionID: "c", BranchID: "b", Seq: 1, Status: domain.TurnRunning, CreatedAt: stamp.Add(1), RunID: &owner})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var r, m, h string
	for i, want := range []string{"c", "b", "a"} {
		runs, next, err := s.ListRunsPage(ctx, "t", "", 1, &owner, r)
		if err != nil || len(runs) != 1 || runs[0].ID != want {
			t.Fatalf("runs %v %v", runs, err)
		}
		r = next
		mems, next, err := s.ListMemoriesPage(ctx, "t", contracts.MemoryFilter{Limit: 1, Query: "稳定"}, m)
		if err != nil || len(mems) != 1 || mems[0].ID != want {
			t.Fatalf("memories %v %v", mems, err)
		}
		m = next
		sess, next, err := s.ListSessionsPage(ctx, "t", contracts.SessionFilter{Limit: 1}, h)
		if err != nil || len(sess) != 1 || sess[0].ID != []string{"c", "a", "b"}[i] || i == 0 && (sess[0].ActiveTurns != 1 || sess[0].LatestRunID != owner) {
			t.Fatalf("sessions %v %v", sess, err)
		}
		h = next
		if i == 0 {
			for _, cursor := range []string{r, h, "bad"} {
				if _, _, err := s.ListRunsPage(ctx, "other", "", 1, &owner, cursor); !errors.Is(err, contracts.ErrPageCursor) {
					t.Fatal(err)
				}
			}
			if _, _, err := s.ListMemoriesPage(ctx, "t", contracts.MemoryFilter{}, m); !errors.Is(err, contracts.ErrPageCursor) {
				t.Fatal(err)
			}
			if err := s.withStateTxLocked(ctx, func() error {
				s.saveRun(domain.Run{ID: "z", TenantID: "t", Status: domain.RunFailed, CreatedAt: stamp.Add(2), InitiatorID: &owner})
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if r != "" || m != "" || h != "" {
		t.Fatal("extra page")
	}
}

func TestSequenceHistoryPages(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "h.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := t.Context()
	inc, err := s.CreateIncident(ctx, "t", "api", "dev")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.withStateTxLocked(ctx, func() error {
		s.saveSession(domain.Session{ID: "s", TenantID: "t", CreatedAt: now()})
		for _, id := range []string{"a", "b"} {
			s.saveTurn(domain.Turn{ID: id, BranchID: id, SessionID: "s", Seq: 1, CreatedAt: now()})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if _, err := s.AppendIncidentEvent(ctx, "t", inc, contracts.IncidentEvent{EventType: id}, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := s.InsertExperience(ctx, memory.Experience{TenantID: "t", RunID: id}); err != nil {
			t.Fatal(err)
		}
	}
	var events, turns, experiences string
	for i := 0; i < 2; i++ {
		e, next, err := s.ListIncidentEventsPage(ctx, "t", inc, 2, 1, events)
		if err != nil || len(e) != 1 || e[0].Version != int64(i+1) {
			t.Fatal(e, err)
		}
		events = next
		tr, next, err := s.ListTurnsPage(ctx, "t", "s", "", 1, turns)
		if err != nil || len(tr) != 1 || tr[0].ID != []string{"a", "b"}[i] {
			t.Fatal(tr, err)
		}
		turns = next
		x, next, err := s.ListExperiencesPage(ctx, "t", "", 1, experiences)
		if err != nil || len(x) != 1 || next == "" || next == experiences {
			t.Fatal(x, err)
		}
		experiences = next
	}
	if events != "" || turns != "" {
		t.Fatal("extra results")
	}
}
