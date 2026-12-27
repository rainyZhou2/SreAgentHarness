package cpsql

import (
	"context"
	"database/sql"
	"fmt"
)

// Published two-column ledgers had no checksums. Each prefix must also
// match its control-plane catalog before any backfill can run.
func preBaselineSQLite() []sqliteVersion {
	return []sqliteVersion{
		{version: "0020_work_core", catalog: "b8e3888ee23caa0d6f3456c4ca0fca3386b7f19ff62a917a5d25aba8c64535a3"},
		{version: "0021_event_inbox_watch", catalog: "6a2a063bb618bb80ab9321ecbc2c370f3a7ed856a81d5e15cbac70890490bf83"},
		{version: "0022_world_state", catalog: "2fea94dbe45336d13135409af320268ba432e14f406b40a15341994523fb6d3a"},
		{version: "0023_action_outcomes", catalog: "22a1c661d2d3b952392413006c7f392cd783a22376f80db30b1234fae7b00adc"},
		{version: "0024_work_evidence", catalog: "b9d6ce9c32dc6d87997db4113fcd9c51c2993deeb441dcf227c4b386410fc4cf"},
		{version: "0025_work_goals_assignments", catalog: "31161005f81ab584453abc8a697b0e3b686f7281b64410f497b418307fd5ccb5"},
		{version: "0027_work_queues", catalog: "dc002de840dafde93d770622f6989f26f9c1c7d3eb9696906a11656a156027fc"},
		{version: "0028_observability_sources", catalog: "1cc9840e89ffa2f6055e2eedd64fcb34718960bfd6d22cefdcbcb18b93d77907"},
		{version: "0029_quota_reservations", catalog: "00a37a9672470009fa278335a418ee1e678d5d14b598dd4ed951cec9c3651abb"},
		{version: "0030_work_graph", catalog: "a12f2642f22e3ea098e235cba3b4f0d5e4ae26c66695a593de1904a2190f94d7"},
		{version: "0031_governance_quality", catalog: "7e8600683a615d818a9726a95ba6687cbb12c40aaed30c833e928819fd5149d8"},
		{version: "0032_alert_layering", catalog: "192ad681d51efb6f847a1ba0e9813ce2f566e1afcbbad51f6f5201698852e9cf"},
		{version: "0033_unified_security", catalog: "ea72f5c63f7a5f22e988a7377420435af391e16494837b416290861d09ab8755"},
		{version: "0038_event_recovery", catalog: "fda6cc2f7a877b1d1936cc6f30a9c223d2ff90b23b74cb2214d11a9da7c3e99a"},
		{version: "0039_work_revocations", catalog: "43e4c661612d9f9339af6931c753564f1d791d217472803a7caca41ffaab52fc"},
		{version: "0040_action_open_targets", catalog: "d4034dc7b89862a0e314d516a259c0550fa1f0ebb7c4bd3d91509e9e37569911"},
		{version: "0041_action_recovery_compat", catalog: "84b794d38cfb59ecf4d3f535d305aad7b81408b63d278db981dc0892002b5747"},
		{version: "0042_event_source_coverage", catalog: "fe20c5f32ce69627e2a3e684a44b95519fd9930d6d689f752c6d21994007cf09"},
		{version: "0047_gpu_placement", catalog: "9e2001692a8b0d9d0578d903b8ce0d26fc3c0e81595b82450a6d4a5c17e50c5a"},
		{version: "0048_incident_duty", catalog: "f9b76ea46ecb29cab93c717fbb4af471e0acbdfef29bbab9954a58fb64bb3ab1"},
		{version: "0049_improvement_deadlines", catalog: "848c2f917d2f12e704a6bd0c6ed566b5a35bb7fefd051f5f9dba8803bcfb1441"},
		{version: "0050_service_windows", catalog: "996b66b6efa92360f9b2c2ae3aa9598591c1f7503b307c4072399b6c2f8af221"},
		{version: "0051_action_reviews", catalog: "05f020a94a2beecca15d2bd7b2760f868683c1a4272f1766361687f9c7dbb91b"},
	}
}

func upgradeSQLite(ctx context.Context, tx *sql.Tx, version string, base sqliteVersion) error {
	// Tables missing in older releases are created at their final shape.
	// Only tables already present need their columns extended.
	changes := []struct{ from, until, sql string }{
		{"0020", "0025", `ALTER TABLE work_run_links ADD COLUMN cost_micros INTEGER NOT NULL DEFAULT 0;
ALTER TABLE work_run_links ADD COLUMN outcome TEXT;
ALTER TABLE work_run_links ADD COLUMN finished_at INTEGER;
ALTER TABLE work_run_links ADD COLUMN evidence_refs TEXT;`},
		{"0021", "0025", `ALTER TABLE event_inbox ADD COLUMN payload_purged_at INTEGER;`},
		{"0020", "0027", `ALTER TABLE agent_works ADD COLUMN queue TEXT NOT NULL DEFAULT 'routine-work'
  CHECK (queue IN ('critical-mitigation','incident-investigate','routine-work','batch-evaluation','background-improvement'));`},
		{"0020", "0030", `ALTER TABLE agent_works ADD COLUMN parent_work_id TEXT;
ALTER TABLE agent_works ADD COLUMN root_work_id TEXT;
ALTER TABLE agent_works ADD COLUMN depth INTEGER NOT NULL DEFAULT 0;`},
		{"0020", "0038", `ALTER TABLE work_events ADD COLUMN correlation_id TEXT;
ALTER TABLE work_events ADD COLUMN correlation_key TEXT;
ALTER TABLE work_events ADD COLUMN received_at INTEGER;`},
		{"0029", "0039", `ALTER TABLE admission_reservations ADD COLUMN work_generation INTEGER NOT NULL DEFAULT 0;`},
		{"0020", "0049", `ALTER TABLE agent_works ADD COLUMN improvement_due_at INTEGER;`},
		{"0023", "0051", `ALTER TABLE work_actions ADD COLUMN review_until INTEGER;`},
	}
	for _, change := range changes {
		if version >= change.from && version < change.until {
			if _, err := tx.ExecContext(ctx, change.sql); err != nil {
				return fmt.Errorf("upgrade SQLite columns %s: %w", change.until, err)
			}
		}
	}
	if err := createMissingSQLiteObjects(ctx, tx, base); err != nil {
		return err
	}
	backfills := []struct{ until, sql string }{
		{"0025", `INSERT INTO work_goals (tenant_id, work_id, generation, goal, goal_hash, created_at)
  SELECT tenant_id, id, generation, goal, goal_hash, created_at FROM agent_works;`},
		{"0027", `UPDATE agent_works SET queue = 'incident-investigate' WHERE kind IN ('incident','ai_infra') AND queue = 'routine-work';
UPDATE agent_works SET queue = 'background-improvement'
  WHERE template_id IN ('postmortem','follow-up') AND queue = 'routine-work';`},
		{"0039", `WITH legacy_keys AS (
  SELECT tenant_id, reservation_id, substr(idempotency_key, length('stage:' || work_id || ':g') + 1) AS suffix
  FROM admission_reservations
  WHERE resource = 'model_run' AND idempotency_key GLOB ('stage:' || work_id || ':g[0-9]*:*')
), generations AS (
  SELECT tenant_id, reservation_id, substr(suffix, 1, instr(suffix, ':') - 1) AS generation FROM legacy_keys
)
UPDATE admission_reservations AS r
SET work_generation = CAST(g.generation AS INTEGER)
FROM generations AS g
WHERE r.tenant_id = g.tenant_id AND r.reservation_id = g.reservation_id
  AND length(g.generation) BETWEEN 1 AND 9 AND g.generation NOT GLOB '*[^0-9]*';

-- Resume cancellation for trees closed before durable revocations existed.
WITH RECURSIVE targets(tenant_id, work_id, generation, source_work_id, source_generation) AS (
  SELECT tenant_id, id, generation, id, generation FROM agent_works WHERE status = 'CANCELLED'
  UNION
  SELECT w.tenant_id, w.id, w.generation, t.source_work_id, t.source_generation
  FROM targets t JOIN agent_works w ON w.tenant_id = t.tenant_id AND w.parent_work_id = t.work_id
)
INSERT INTO work_revocations (tenant_id, work_id, generation, source_work_id, source_generation, created_at, next_attempt_at)
SELECT tenant_id, work_id, generation, source_work_id, source_generation, 0, 0 FROM targets WHERE TRUE
ON CONFLICT DO NOTHING;

WITH RECURSIVE history(tenant_id, work_id, source_work_id, source_generation, cutoff) AS (
  SELECT e.tenant_id, e.work_id, e.work_id, CAST(json_extract(e.payload, '$.generation') AS INTEGER), e.occurred_at
  FROM work_events e JOIN agent_works w ON w.tenant_id=e.tenant_id AND w.id=e.work_id
  WHERE e.type='work.status_changed' AND json_extract(e.payload, '$.to')='CANCELLED' AND w.status<>'CANCELLED'
  UNION
  SELECT w.tenant_id, w.id, h.source_work_id, h.source_generation, h.cutoff
  FROM history h JOIN agent_works w ON w.tenant_id=h.tenant_id AND w.parent_work_id=h.work_id
  WHERE w.created_at <= h.cutoff
), generations AS (
  SELECT h.*, CASE WHEN h.work_id=h.source_work_id THEN h.source_generation
    ELSE (SELECT max(g.generation) FROM work_goals g
          WHERE g.tenant_id=h.tenant_id AND g.work_id=h.work_id AND g.created_at<=h.cutoff)
    END AS generation
  FROM history h WHERE h.source_generation>0
)
INSERT INTO work_revocations (tenant_id, work_id, generation, source_work_id, source_generation, created_at, next_attempt_at)
SELECT tenant_id, work_id, generation, source_work_id, source_generation, cutoff, 0
FROM generations WHERE generation>0 ON CONFLICT DO NOTHING;`},
		{"0049", `UPDATE agent_works SET improvement_due_at=unixepoch(json_extract(goal, '$.deadline')) * 1000000
WHERE status NOT IN ('SUCCEEDED','FAILED','CANCELLED')
  AND CASE WHEN json_valid(goal) THEN json_extract(goal, '$.labels.improvement')='true'
    AND json_extract(goal, '$.labels.source_work')<>'' END;`},
	}
	for _, fill := range backfills {
		if version < fill.until {
			if _, err := tx.ExecContext(ctx, fill.sql); err != nil {
				return fmt.Errorf("backfill SQLite %s: %w", fill.until, err)
			}
		}
	}
	if _, err := tx.ExecContext(ctx, "DROP TABLE main.cp_schema_migrations"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, createSQLiteLedger); err != nil {
		return err
	}
	return base.record(ctx, tx)
}

func createMissingSQLiteObjects(ctx context.Context, tx *sql.Tx, base sqliteVersion) error {
	rows, err := tx.QueryContext(ctx, "SELECT name FROM main.sqlite_schema WHERE name NOT GLOB 'sqlite_*'")
	if err != nil {
		return err
	}
	defer rows.Close()
	existing := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return err
		}
		existing[name] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, obj := range base.objects {
		if !existing[obj.name] {
			if _, err := tx.ExecContext(ctx, obj.ddl); err != nil {
				return fmt.Errorf("install SQLite object %s: %w", obj.name, err)
			}
		}
	}
	return nil
}
