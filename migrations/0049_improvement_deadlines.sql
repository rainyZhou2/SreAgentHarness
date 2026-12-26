ALTER TABLE agent_works ADD COLUMN improvement_due_at TIMESTAMPTZ;
UPDATE agent_works SET improvement_due_at=(goal->>'deadline')::timestamptz
WHERE status NOT IN ('SUCCEEDED','FAILED','CANCELLED')
  AND goal->'labels'->>'improvement'='true' AND goal->'labels'->>'source_work'<>''
  AND goal->>'deadline' IS NOT NULL;
CREATE INDEX agent_works_improvement_due ON agent_works(improvement_due_at,tenant_id,id)
    WHERE improvement_due_at IS NOT NULL AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED');
CREATE INDEX agent_works_source ON agent_works(tenant_id, (goal::jsonb->'labels'->>'source_work'), created_at DESC, id DESC)
    WHERE (goal::jsonb->'labels'->>'source_work') IS NOT NULL;

DO $$
DECLARE
  ledger regclass := 'schema_migrations'::regclass;
  baseline text;
BEGIN
  CREATE SCHEMA harness_compat_0048;
  FOREACH baseline IN ARRAY ARRAY['0041_action_recovery_compat', '0044_compensation_work_claim', '0045_legacy_runtime_schema_views', '0046_compensation_scheduler_retirement','0047_gpu_placement','0048_incident_duty'] LOOP
    EXECUTE format($view$
      CREATE OR REPLACE VIEW %1$I.schema_migrations AS
      SELECT DISTINCT version, applied_at FROM %2$s
      WHERE version <= %3$L
        AND (SELECT max(version) FROM %2$s) = '0049_improvement_deadlines'
    $view$, 'harness_compat_' || left(baseline, 4), ledger, baseline);
  END LOOP;
END $$;
