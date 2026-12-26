CREATE TABLE service_windows (
    tenant_id TEXT NOT NULL,
    service_ref TEXT NOT NULL,
    start_at TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    content_hash TEXT NOT NULL,
    recorded_by TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, service_ref, start_at)
);

ALTER TABLE service_windows ENABLE ROW LEVEL SECURITY;
ALTER TABLE service_windows FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON service_windows USING (harness_tenant_visible(tenant_id)) WITH CHECK (harness_tenant_visible(tenant_id));

DO $$
DECLARE
  ledger regclass := 'schema_migrations'::regclass;
  baseline text;
BEGIN
  CREATE SCHEMA harness_compat_0049;
  FOREACH baseline IN ARRAY ARRAY['0041_action_recovery_compat', '0044_compensation_work_claim', '0045_legacy_runtime_schema_views', '0046_compensation_scheduler_retirement','0047_gpu_placement','0048_incident_duty','0049_improvement_deadlines'] LOOP
    EXECUTE format($view$
      CREATE OR REPLACE VIEW %1$I.schema_migrations AS
      SELECT DISTINCT version, applied_at FROM %2$s
      WHERE version <= %3$L
        AND (SELECT max(version) FROM %2$s) = '0050_service_windows'
    $view$, 'harness_compat_' || left(baseline, 4), ledger, baseline);
  END LOOP;
END $$;
