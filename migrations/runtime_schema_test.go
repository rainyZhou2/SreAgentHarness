package migrations_test

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/migrations"
)

func TestLegacyRuntimeSchemaAfterUpgrade(t *testing.T) {
	pool := freshDB(t)
	ctx := context.Background()
	const head = "0051_action_reviews"
	if err := migrations.Apply(ctx, pool); err != nil {
		t.Fatal(err)
	}
	for _, baseline := range []struct{ schema, version string }{
		{"harness_compat_0041", "0041_action_recovery_compat"},
		{"harness_compat_0044", "0044_compensation_work_claim"},
		{"harness_compat_0045", "0045_legacy_runtime_schema_views"},
		{"harness_compat_0046", "0046_compensation_scheduler_retirement"},
		{"harness_compat_0047", "0047_gpu_placement"},
		{"harness_compat_0048", "0048_incident_duty"},
		{"harness_compat_0049", "0049_improvement_deadlines"},
		{"harness_compat_0050", "0050_service_windows"},
	} {
		t.Run(baseline.schema, func(t *testing.T) {
			cfg := pool.Config()
			cfg.ConnConfig.RuntimeParams["search_path"] = baseline.schema + ",public"
			legacy, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer legacy.Close()
			const current = `SELECT coalesce(max(version), '') FROM schema_migrations`
			var version string
			if err := legacy.QueryRow(ctx, current).Scan(&version); err != nil || version != baseline.version {
				t.Fatalf("legacy startup sees %q, want %q: %v", version, baseline.version, err)
			}
			var sameLedger bool
			if err := legacy.QueryRow(ctx, `SELECT to_regclass('work_actions') = 'public.work_actions'::regclass`).
				Scan(&sameLedger); err != nil || !sameLedger {
				t.Fatalf("legacy and current replicas must share the action ledger: %v", err)
			}
			if err := migrations.Apply(ctx, legacy); err == nil || !strings.Contains(err.Error(), "migration ledger is not a table") {
				t.Fatalf("migration command accepted a legacy runtime connection: %v", err)
			}
			if _, err := legacy.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('legacy-write')`); err == nil {
				t.Fatal("legacy runtime view allowed a write")
			}
			if err := pool.QueryRow(ctx, current).Scan(&version); err != nil || version != head {
				t.Fatalf("canonical ledger reads %q, want %q: %v", version, head, err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('9999_unknown_migration')`); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if _, err := pool.Exec(ctx, `DELETE FROM schema_migrations WHERE version='9999_unknown_migration'`); err != nil {
					t.Error(err)
				}
			})
			if err := legacy.QueryRow(ctx, current).Scan(&version); err != nil || version != "" {
				t.Fatalf("legacy startup accepted an uncertified migration: version=%q err=%v", version, err)
			}
		})
	}
}
