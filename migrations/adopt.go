package migrations

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func convert(ctx context.Context, tx pgx.Tx, base migration) error {
	if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout='5s';
 SELECT pg_catalog.set_config('search_path',pg_catalog.format('%I, pg_temp',current_schema()),true);
 LOCK TABLE schema_migrations IN ACCESS EXCLUSIVE MODE`); err != nil {
		return err
	}
	var offline bool
	if err := tx.QueryRow(ctx, `SELECT NOT EXISTS (
 SELECT FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND (backend_type IS NULL OR backend_type='client backend')
 ) AND NOT EXISTS (SELECT FROM pg_prepared_xacts WHERE database=current_database())`).Scan(&offline); err != nil {
		return err
	}
	if !offline {
		return errors.New("baseline adoption needs exclusive database access: stop all other clients and resolve prepared transactions")
	}
	var history string
	if err := tx.QueryRow(ctx, `SELECT CASE WHEN count(*) IN (51,52) AND bool_and(version ~ '^[0-9]{4}_[a-z0-9_]+$')
 THEN string_agg(version || chr(10), '' ORDER BY version COLLATE "C") ELSE '' END
 FROM (SELECT version FROM schema_migrations ORDER BY version COLLATE "C" LIMIT 53) versions`).Scan(&history); err != nil {
		return err
	}

	// Only these complete, ordered ledgers share the final data layout.
	switch fmt.Sprintf("%x", sha256.Sum256([]byte(history))) {
	case "7c959467b16564579481761bd97212929db71aac8eec6ef1ad8239f968c3119f":
		if _, err := tx.Exec(ctx, `
CREATE INDEX idx_memories_history ON agent_memories (tenant_id, updated_at DESC, id DESC);
CREATE INDEX idx_experiences_history ON experiences (tenant_id, created_at DESC, id DESC);
CREATE INDEX idx_turns_history ON conversation_turns (tenant_id, session_id, branch_id, seq);
CREATE INDEX idx_run_tenant_live ON agent_runs (tenant_id, status, lease_until)
 WHERE status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')`); err != nil {
			return fmt.Errorf("upgrade history indexes: %w", err)
		}
	case "9ce87f6dc63481dc177a5a69cfd8d547f6371c9ac4fde601e5bbe9b1cca7822a":
	default:
		return errors.New("unsupported migration ledger: restore a verified 0051 or 0052 backup before baseline adoption")
	}
	if err := removeCompatibility(ctx, tx); err != nil {
		return err
	}
	var gate bool
	if err := tx.QueryRow(ctx, `SELECT retirement_approved FROM compensation_scheduler_gate WHERE id FOR UPDATE`).Scan(&gate); err != nil {
		return fmt.Errorf("verify scheduler retirement gate: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM schema_migrations; ALTER TABLE schema_migrations ADD COLUMN checksum text NOT NULL`); err != nil {
		return err
	}
	if err := reconcileSchema(ctx, tx, base.sql); err != nil {
		return fmt.Errorf("verify baseline: %w", err)
	}
	return base.record(ctx, tx)
}

func removeCompatibility(ctx context.Context, tx pgx.Tx) error {
	for _, suffix := range []string{"0041", "0044", "0045", "0046", "0047", "0048", "0049", "0050", "0051"} {
		schema := "harness_compat_" + suffix
		var exists, owned bool
		if err := tx.QueryRow(ctx, `SELECT to_regnamespace($1) IS NOT NULL, EXISTS (
 SELECT FROM pg_rewrite r JOIN pg_depend d ON d.classid='pg_rewrite'::regclass AND d.objid=r.oid
 WHERE r.ev_class=to_regclass($1||'.schema_migrations') AND d.refclassid='pg_class'::regclass
 AND d.refobjid='schema_migrations'::regclass)`, schema).Scan(&exists, &owned); err != nil {
			return err
		}
		if !exists {
			continue
		}
		if !owned {
			return fmt.Errorf("unrecognized compatibility schema %s", schema)
		}
		if _, err := tx.Exec(ctx, `DROP VIEW `+schema+`.schema_migrations; DROP SCHEMA `+schema+` RESTRICT`); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, `
 DROP TRIGGER legacy_reservation_generation ON admission_reservations;
 DROP FUNCTION set_legacy_reservation_generation();
 DROP TRIGGER compensation_work_claim ON agent_works;
 DROP FUNCTION restrict_compensation_work_claim();
 ALTER TABLE memory_outcomes FORCE ROW LEVEL SECURITY`)
	return err
}
