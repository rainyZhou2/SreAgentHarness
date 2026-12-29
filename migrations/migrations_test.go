package migrations

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/memory"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pgdriver"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/work"
)

var updateChecksums = flag.Bool("update-checksums", false, "record checksums of new migrations in checksums.sha256")

func TestMigrationsAreAppendOnly(t *testing.T) {
	plan, err := embeddedPlan()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("checksums.sha256")
	if err != nil {
		t.Fatal(err)
	}
	remaining := string(data)
	var added strings.Builder
	for _, m := range plan {
		entry := fmt.Sprintf("%s  %s.sql\n", m.checksum, m.version)
		if remaining == "" {
			added.WriteString(entry)
			continue
		}
		rest, ok := strings.CutPrefix(remaining, entry)
		if !ok {
			t.Fatalf("recorded migration %s changed, moved or was removed", m.version)
		}
		remaining = rest
	}
	if remaining != "" {
		t.Fatal("migration files missing from the embedded plan")
	}
	if added.Len() == 0 {
		return
	}
	if !*updateChecksums {
		t.Fatalf("run go test ./migrations -run AppendOnly -update-checksums to record:\n%s", added.String())
	}
	out, err := os.OpenFile("checksums.sha256", os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := out.WriteString(added.String()); err != nil {
		t.Error(err)
	}
	if err := out.Close(); err != nil {
		t.Error(err)
	}
}

// freshDB creates an empty database next to HARNESS_PG_TEST_URL.
func freshDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("HARNESS_PG_TEST_URL")
	if url == "" {
		t.Skip("HARNESS_PG_TEST_URL not set")
	}
	ctx := t.Context()
	admin, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	name := "migration_" + uuid.NewString()[:8]
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name+" TEMPLATE template0 ENCODING 'UTF8'"); err != nil {
		t.Fatalf("cannot create a scratch database: %v", err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestUpgradeKeepsOldRecordsReadable(t *testing.T) {
	pool := previousDatabase(t, 51)
	ctx := t.Context()
	const tn = "compat"
	runID, memID, workID := uuid.NewString(), uuid.NewString(), uuid.NewString()
	t0 := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)

	execSQL(t, pool, `INSERT INTO agent_profiles (tenant_id, profile_id, version, spec, spec_hash, status)
		VALUES ($1, 'sre-diagnosis', 1, '{"max_steps": 10}', 'sha256:x', 'ACTIVE')`, tn)
	execSQL(t, pool, `INSERT INTO agent_runs (id, tenant_id, profile_id, profile_version, status, create_idempotency_key, goal_ref,
		result_ref, initiator_type, initiator_id, created_at, updated_at)
		VALUES ($1, $2, 'sre-diagnosis', 1, 'COMPLETED', 'k1', 'goal://checkout 5xx', 'res://1', 'user', 'alice', $3, $3)`,
		runID, tn, t0)

	execSQL(t, pool, `INSERT INTO agent_memories (id, tenant_id, scope, scope_id, memory_type, status, subject, title, content_text,
		content_ref, content_hash, created_by) VALUES ($1, $2, 'organization', '', 'procedural', 'APPROVED', 'checkout:rollback',
		'Roll back checkout', 'Roll back to the previous image', 'mem://x', 'sha256:m', 'alice')`, memID, tn)

	var tpl work.Template
	for _, x := range work.Builtin() {
		if x.ID == "incident" {
			tpl = x
		}
	}
	if err := tpl.Normalize(); err != nil {
		t.Fatal(err)
	}
	execSQL(t, pool, `INSERT INTO agent_works (id, tenant_id, kind, status, title, goal, goal_hash, template, template_id, template_version,
		priority, version, last_event_seq, wake_at, queue, create_idempotency_key, create_request_hash, created_at, updated_at)
		VALUES ($1, $2, 'incident', 'ACTIVE', 'checkout 5xx', $3, 'sha256:g', $4, 'incident', 1, 10, 1, 0, $5, 'incident-investigate', 'w1', 'sha256:r', $5, $5)`,
		workID, tn, `{"intent":"mitigate","subject_refs":["service://prod/checkout"]}`, mustJSON(t, tpl), t0)

	// Upgrade to the latest schema, twice (idempotent).
	if err := AdoptBaseline(ctx, pool); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if err := Apply(ctx, pool); err != nil {
		t.Fatalf("re-apply: %v", err)
	}

	store := pg.New(pool, pg.Config{})
	run, err := store.GetRun(ctx, tn, runID)
	if err != nil || string(run.Status) != "COMPLETED" || run.ProfileID != "sre-diagnosis" {
		t.Fatalf("v1 run after upgrade: %v %+v", err, run)
	}
	memoryCtx := memory.WithAccessContext(ctx, memory.AccessContext{TenantID: tn, Subjects: []string{"role:admin"}})
	m, err := store.GetMemory(memoryCtx, tn, memID)
	if err != nil || m.Title != "Roll back checkout" || m.Applicability != nil || m.Verification.SuccessCount != 0 {
		t.Fatalf("v1 memory after upgrade: %v %+v", err, m)
	}
	cp := cpsql.OpenPostgres(pgdriver.Wrap(pool))
	t.Cleanup(func() {
		if err := cp.Close(); err != nil {
			t.Error(err)
		}
	})
	w, err := cp.GetWork(ctx, tn, workID)
	if err != nil {
		t.Fatalf("v2 Work after upgrade: %v", err)
	}
	if w.Queue != work.QueueIncident || w.Title != "checkout 5xx" || w.Priority != 10 || len(w.Template.Stages) == 0 {
		t.Fatalf("v2 Work after upgrade: %+v", w)
	}
	// The upgraded Work keeps working with today's code.
	if _, err := cp.ApplyWork(ctx, work.Mutation{TenantID: tn, WorkID: workID, ActorType: "user", ActorID: "op",
		ExpectedVersion: w.Version, Now: time.Now(), Reason: ptr("checked after upgrade")}); err != nil {
		t.Fatalf("mutate upgraded Work: %v", err)
	}
}

func ptr[T any](v T) *T { return &v }

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Seed the historical layout directly. Current store queries require post-baseline columns.
func legacyIncident(t *testing.T, pool *pgxpool.Pool, tenant, key string, at time.Time) work.Work {
	t.Helper()
	for _, tpl := range work.Builtin() {
		if tpl.ID != "incident" {
			continue
		}
		if err := tpl.Normalize(); err != nil {
			t.Fatal(err)
		}
		id := uuid.NewString()
		execSQL(t, pool, `INSERT INTO agent_works (id,tenant_id,kind,status,title,goal,goal_hash,template,template_id,template_version,
 queue,wake_at,create_idempotency_key,create_request_hash,created_at,updated_at)
 VALUES ($1,$2,'incident','ACTIVE',$3,$4,'sha256:g',$5,'incident',1,'incident-investigate',$6,$3,'sha256:r',$6,$6)`,
			id, tenant, key, mustJSON(t, work.GoalSpec{Intent: key}), mustJSON(t, tpl), at)
		return work.Work{ID: id, TenantID: tenant}
	}
	t.Fatal("missing incident template")
	return work.Work{}
}
