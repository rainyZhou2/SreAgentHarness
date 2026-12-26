CREATE TABLE incident_duties (
    tenant_id TEXT NOT NULL,
    work_id UUID NOT NULL,
    generation INTEGER NOT NULL CHECK (generation > 0),
    state JSONB NOT NULL,
    next_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, work_id),
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX incident_duties_due ON incident_duties(next_at, tenant_id, work_id) WHERE next_at IS NOT NULL;

ALTER TABLE incident_duties ENABLE ROW LEVEL SECURITY;
ALTER TABLE incident_duties FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON incident_duties USING (harness_tenant_visible(tenant_id)) WITH CHECK (harness_tenant_visible(tenant_id));

DO $$
DECLARE
  ledger regclass := 'schema_migrations'::regclass;
  baseline text;
BEGIN
  CREATE SCHEMA harness_compat_0047;
  FOREACH baseline IN ARRAY ARRAY['0041_action_recovery_compat', '0044_compensation_work_claim', '0045_legacy_runtime_schema_views', '0046_compensation_scheduler_retirement','0047_gpu_placement'] LOOP
    EXECUTE format($view$
      CREATE OR REPLACE VIEW %1$I.schema_migrations AS
      SELECT DISTINCT version, applied_at FROM %2$s
      WHERE version <= %3$L
        AND (SELECT max(version) FROM %2$s) = '0048_incident_duty'
    $view$, 'harness_compat_' || left(baseline, 4), ledger, baseline);
  END LOOP;
END $$;
