ALTER TABLE work_actions ADD COLUMN review_until TIMESTAMPTZ;
CREATE INDEX idx_work_actions_review ON work_actions (tenant_id, id) WHERE state = 'WAITING_APPROVAL';

DO $$
DECLARE
  ledger regclass := 'schema_migrations'::regclass;
  baseline text;
BEGIN
  CREATE SCHEMA harness_compat_0050;
  FOREACH baseline IN ARRAY ARRAY['0041_action_recovery_compat', '0044_compensation_work_claim', '0045_legacy_runtime_schema_views', '0046_compensation_scheduler_retirement','0047_gpu_placement','0048_incident_duty','0049_improvement_deadlines','0050_service_windows'] LOOP
    EXECUTE format($view$
      CREATE OR REPLACE VIEW %1$I.schema_migrations AS
      SELECT DISTINCT version, applied_at FROM %2$s
      WHERE version <= %3$L
        AND (SELECT max(version) FROM %2$s) = '0051_action_reviews'
    $view$, 'harness_compat_' || left(baseline, 4), ledger, baseline);
  END LOOP;
END $$;
