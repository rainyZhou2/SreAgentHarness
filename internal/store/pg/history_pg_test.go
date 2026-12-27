package pg

import (
	"errors"
	"testing"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/memory"
	contracts "go-sre-harness/internal/store"
)

func TestMemoryAccessTenantMismatchPostgres(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	tenant := newID()
	m := seedHistoryMemory(t, admin, tenant)
	ctx := memory.WithAccessContext(WithTenant(t.Context(), tenant), memory.AccessContext{TenantID: newID(), Subjects: []string{"role:admin"}})
	if ms, err := app.ListMemories(ctx, tenant, MemoryFilter{}); err != nil || len(ms) != 0 {
		t.Fatalf("foreign access listed %d memories: %v", len(ms), err)
	}
	if _, err := app.GetMemory(ctx, tenant, m.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("foreign access read memory: %v", err)
	}
}

func seedHistoryMemory(t *testing.T, admin *Store, tenant string) memory.Memory {
	t.Helper()
	m, created, err := admin.CreateMemory(t.Context(), memory.NewMemory{TenantID: tenant, Scope: "service", ScopeID: "api", Type: "procedural", Status: "APPROVED", Subject: "history:" + newID(), Title: "history", Content: "history", ContentHash: newID(), Trust: "T3", Sensitivity: "internal", CreatedBy: "test"})
	if err != nil || !created {
		t.Fatalf("seed memory created=%v: %v", created, err)
	}
	return m
}

func TestHistoryPagesPostgres(t *testing.T) {
	admin, app, _ := pgTestStores(t)
	tenant, incident, alice := newID(), newID(), "alice"
	ctx := memory.WithAccessContext(WithTenant(t.Context(), tenant), memory.AccessContext{TenantID: tenant, Subjects: []string{"role:admin"}})
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := admin.pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("INSERT INTO incidents(id,tenant_id,service_id,environment,status,memory_version) VALUES($1,$2,'svc','prod','open',3)", incident, tenant)
	var session domain.Session
	when := time.Date(2026, 1, 1, 12, 1, 0, 123456000, time.UTC)
	for i := 1; i <= 3; i++ {
		run, _ := seedRun(t, admin, tenant)
		actor := alice
		if i == 3 {
			actor = "bob"
		}
		exec("UPDATE agent_runs SET initiator_id=$2,created_at=$3 WHERE id=$1", run, actor, when)
		s, _, err := app.CreateSession(ctx, domain.CreateSessionRequest{TenantID: tenant, ActorID: actor, ProfileID: "p", ProfileVersion: 3, Title: "chat", IdempotencyKey: newID()})
		if err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			session = s
		}
		exec("UPDATE conversation_sessions SET created_at=$1 WHERE id=$2", when, s.ID)
		exec(`INSERT INTO conversation_turns (id,tenant_id,session_id,branch_id,run_id,seq,input_ref,input_hash,client_request_id,created_by,status,created_at)
			VALUES($1,$2,$3,$4,$5,$6,'r','h',$7,'alice','COMPLETED',$8)`, newID(), tenant, session.ID, session.DefaultBranchID, run, i, newID(), when.Add(time.Hour))
		m := seedHistoryMemory(t, admin, tenant)
		exec("UPDATE agent_memories SET updated_at=$1 WHERE id=$2", when, m.ID)
		exec(`INSERT INTO experiences(id,tenant_id,run_id,outcome,lessons_ref,source_refs,quality_state,extractor_version,created_at)
			VALUES($1,$2,$3,'ok','r','[]','VERIFIED','v1',$4)`, newID(), tenant, run, when)
		exec(`INSERT INTO incident_memory_events(tenant_id,incident_id,version,event_type,actor_type,payload)
			VALUES($1,$2,$3,'evidence_added','user','{}')`, tenant, incident, i)
	}
	runs, next, err := app.ListRunsPage(ctx, tenant, "", 1, &alice, "")
	if err != nil || len(runs) != 1 || next == "" {
		t.Fatalf("runs: %d %q %v", len(runs), next, err)
	}
	if _, _, err := app.ListRunsPage(ctx, tenant, "", 1, nil, next); !errors.Is(err, contracts.ErrPageCursor) {
		t.Fatalf("owner mismatch: %v", err)
	}
	more, end, err := app.ListRunsPage(ctx, tenant, "", 1, &alice, next)
	if err != nil || len(more) != 1 || end != "" || more[0].ID >= runs[0].ID || *more[0].InitiatorID != alice {
		t.Fatalf("runs with tie: %d %q %v", len(more), end, err)
	}
	sf := SessionFilter{CreatedBy: alice, Limit: 1}
	sessions, next, err := app.ListSessionsPage(ctx, tenant, sf, "")
	if err != nil || len(sessions) != 1 || next == "" || sessions[0].ID != session.ID || sessions[0].Turns != 3 || !sessions[0].LastActivityAt.Equal(when.Add(time.Hour)) {
		t.Fatalf("sessions: %+v %v", sessions, err)
	}
	sessions, end, err = app.ListSessionsPage(ctx, tenant, sf, next)
	if err != nil || len(sessions) != 1 || end != "" || sessions[0].ID == session.ID {
		t.Fatalf("session continuation: %+v %v", sessions, err)
	}
	ts, next, err := app.ListTurnsPage(ctx, tenant, session.ID, "", 2, "")
	if err != nil || len(ts) != 2 || ts[0].Seq != 1 || next == "" {
		t.Fatalf("turns: %+v %v", ts, err)
	}
	ts, end, err = app.ListTurnsPage(ctx, tenant, session.ID, "", 2, next)
	if err != nil || len(ts) != 1 || ts[0].Seq != 3 || end != "" {
		t.Fatalf("turn continuation: %+v %v", ts, err)
	}
	mf := MemoryFilter{Limit: 2, Scope: "service", Query: "history"}
	ms, next, err := app.ListMemoriesPage(ctx, tenant, mf, "")
	if err != nil || len(ms) != 2 || next == "" {
		t.Fatalf("memories: %d %v", len(ms), err)
	}
	if _, _, err := app.ListMemoriesPage(WithTenant(t.Context(), tenant), tenant, mf, next); !errors.Is(err, contracts.ErrPageCursor) {
		t.Fatalf("changed ACL: %v", err)
	}
	rest, end, err := app.ListMemoriesPage(ctx, tenant, mf, next)
	if err != nil || len(rest) != 1 || rest[0].ID >= ms[1].ID || end != "" {
		t.Fatalf("memory continuation: %d %v", len(rest), err)
	}
	xs, next, err := app.ListExperiencesPage(ctx, tenant, "", 2, "")
	if err != nil || len(xs) != 2 || next == "" {
		t.Fatalf("experiences: %d %v", len(xs), err)
	}
	tail, end, err := app.ListExperiencesPage(ctx, tenant, "", 2, next)
	if err != nil || len(tail) != 1 || tail[0].ID >= xs[1].ID || end != "" {
		t.Fatalf("experience continuation: %d %v", len(tail), err)
	}
	es, next, err := app.ListIncidentEventsPage(ctx, tenant, incident, 2, 1, "")
	if err != nil || len(es) != 1 || next == "" || es[0].Version != 1 {
		t.Fatalf("events: %+v %v", es, err)
	}
	if _, _, err := app.ListIncidentEventsPage(ctx, tenant, incident, 3, 1, next); !errors.Is(err, contracts.ErrPageCursor) {
		t.Fatalf("version mismatch: %v", err)
	}
	es, end, err = app.ListIncidentEventsPage(ctx, tenant, incident, 2, 1, next)
	if err != nil || len(es) != 1 || end != "" || es[0].Version != 2 {
		t.Fatalf("event continuation: %+v %v", es, err)
	}
}
