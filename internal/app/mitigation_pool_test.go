package app

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/store/pg"
	"go-sre-harness/internal/work"
	"go-sre-harness/migrations"
)

func TestMitigationBudget(t *testing.T) {
	for _, n := range []string{"-1", "65536", "1s"} {
		if _, err := databaseConfig(func(k string) string {
			if k == "HARNESS_DB_CRITICAL_RESERVED" {
				return n
			}
			return ""
		}); err == nil {
			t.Errorf("accepted %s", n)
		}
	}
	for _, test := range []struct {
		mode                     string
		reserve, minimum, normal int32
	}{
		{"scheduler", 2, 2, 4}, {"all", 1, 0, 5}, {"scheduler", 0, 0, 6}, {"worker", 1, 0, 0}, {"api", 1, 0, 0}, {"scheduler", 6, 0, 0}, {"scheduler", 2, 5, 0},
	} {
		d := databaseSettings{poolMax: 6, criticalReserved: test.reserve}
		c, err := d.writer("postgres://localhost/db?pool_max_conns=20")
		if err != nil {
			t.Fatal(err)
		}
		c.MinConns = test.minimum
		reserve, err := d.splitWriter(c, test.mode)
		if test.normal == 0 {
			if err == nil || c.MaxConns != 6 {
				t.Fatalf("accepted invalid split %+v", test)
			}
			continue
		}
		if err != nil || c.MaxConns != test.normal || c.MinConns != test.minimum || (reserve == nil) != (test.reserve == 0) {
			t.Fatalf("split %+v %v", test, err)
		}
		if reserve != nil && (reserve.MaxConns != test.reserve || reserve.MinIdleConns != 0 || reserve.MinConns != 0 || reserve.PrepareConn == nil || reserve.ConnConfig == c.ConnConfig) {
			t.Fatalf("invalid reserved config %+v", test)
		}
	}
}

func TestMitigationUnderPoolSaturation(t *testing.T) {
	url := os.Getenv("HARNESS_PG_TEST_URL")
	if url == "" {
		t.Skip("HARNESS_PG_TEST_URL not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	d := databaseSettings{criticalReserved: 1, poolMax: 2}
	config, err := d.writer(url)
	if err != nil {
		t.Fatal(err)
	}
	special, err := d.splitWriter(config, "scheduler")
	if err != nil {
		t.Fatal(err)
	}
	normal, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer normal.Close()
	if err := migrations.Apply(ctx, normal); err != nil {
		t.Fatal(err)
	}
	reserved, err := pgxpool.NewWithConfig(ctx, special)
	if err != nil {
		t.Fatal(err)
	}
	defer reserved.Close()
	s := d.control(normal, reserved)
	defer s.Close()
	tenant := cpkit.NewID()
	ctx = pg.WithTenant(ctx, tenant)
	critical := admission.WithCriticalWork(ctx)
	var scope string
	if err := s.DB().QueryRowContext(critical, "SELECT current_setting('app.tenant_id')").Scan(&scope); err != nil || scope != tenant {
		t.Fatalf("reserved writer scope %q: %v", scope, err)
	}
	w, _, err := s.CreateWork(ctx, work.NewWork{TenantID: tenant, Kind: work.KindIncident, Title: "urgent", Queue: work.QueueCritical,
		Goal: work.GoalSpec{Intent: "verify", SubjectRefs: []string{"service://test/a"}}, ActorType: "user", ActorID: "operator",
		Template: work.Template{ID: "urgent", Version: 1, Stages: []work.Stage{{ID: "confirm", Type: work.StageConfirm}}}, IdempotencyKey: cpkit.NewID()})
	if err != nil {
		t.Fatal(err)
	}
	held, err := normal.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	limited, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	err = s.DB().PingContext(limited)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ordinary access used reserve: %v", err)
	}
	loop, end := context.WithCancel(ctx)
	o := &orchestration.Orchestrator{Store: s, Owner: "scheduler", Clock: time.Now, Poll: time.Millisecond * 50}
	done := make(chan error, 1)
	go func() { done <- o.Run(loop) }()
	defer func() {
		end()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		item, err := s.GetWork(critical, tenant, w.ID)
		if err != nil {
			t.Fatal(err)
		}
		if item.Status == work.StatusWaiting && item.LeaseOwner == "" {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("critical work stalled: %s", item.Status)
		}
	}
	if normal.Stat().AcquiredConns() != 1 || reserved.Stat().MaxConns() != 1 {
		t.Fatal("pool budget changed")
	}
}
