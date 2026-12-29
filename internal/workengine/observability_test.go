package workengine

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/pgmetrics"
	"go-sre-harness/internal/work"
)

// The shipped alert rules and dashboard reference only metrics the harness
// exports (RFC §21.3): a renamed metric must not silently blind an alert.
func TestDashboardsReferenceExportedMetrics(t *testing.T) {
	s, err := cpsql.OpenSQLite(filepath.Join(t.TempDir(), "cp.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// One open Work so the scrape-time Work gauge has a sample.
	tpl := work.Builtin()[0]
	if _, _, err := s.CreateWork(context.Background(), work.NewWork{TenantID: "t", Kind: work.KindIncident, Title: "x",
		Goal: work.GoalSpec{Intent: "mitigate", SubjectRefs: []string{"service://prod/x"}}, Template: tpl,
		IdempotencyKey: "k", Now: time.Now()}); err != nil {
		t.Fatal(err)
	}
	m := obs.NewMetrics()
	pool, err := pgxpool.New(t.Context(), "postgres://localhost/metrics?pool_min_conns=0&pool_min_idle_conns=0")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pgmetrics.Pool(m.Reg, pool)
	pgmetrics.Recovery(m.Reg, func(context.Context) (int64, float64, error) { return 1, 2, nil }, func(context.Context) (cpsql.ControlHealth, error) {
		age := 1.0
		return cpsql.ControlHealth{CheckpointAge: &age}, nil
	})
	om := orchestration.NewMetrics(m.Reg, s)
	om.GuardDenied("scope", "x") // counters export once touched
	// Current control-plane metrics are exported once touched too.
	om.RunWake("woken")
	om.Dispatch("deployment.rollback", "R2", "applied")
	om.Reconciled("applied", time.Second)
	om.ApprovalLag("approve", time.Second)
	om.CollectorStale("stale")
	om.Snapshot(time.Millisecond, "ok", 1, 0)
	bm := NewBrokerMetrics(m.Reg)
	bm.Query("metrics", "prometheus", "ok", time.Second, false)
	bm.Denied("scope")
	bm.Breaker("loki", "open")
	var b strings.Builder
	m.Reg.Write(context.Background(), &b)
	exported := map[string]bool{}
	for _, line := range strings.Split(b.String(), "\n") {
		if strings.HasPrefix(line, "# TYPE ") {
			exported[strings.Fields(line)[2]] = true
		}
	}
	ref := regexp.MustCompile(`harness_[a-z0-9_]+`)
	for _, f := range []string{"../../deploy/observability/harness-alerts.yaml", "../../deploy/observability/harness-dashboard.json"} {
		body, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range ref.FindAllString(string(body), -1) {
			base := name
			for _, suf := range []string{"_bucket", "_sum", "_count"} {
				base = strings.TrimSuffix(base, suf)
			}
			if !exported[base] && !strings.HasPrefix(base, "harness_v2") {
				t.Errorf("%s references %s, which is not exported", filepath.Base(f), name)
			}
		}
	}
}
