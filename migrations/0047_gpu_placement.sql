CREATE INDEX active_action_holds ON admission_reservations(tenant_id,owner,work_id,work_generation)
    WHERE status='ACTIVE' AND resource IN ('gpu_devices','hourly_usd_micros','failover_rps');

CREATE TABLE shared_capacity (
    device_key TEXT PRIMARY KEY,
    verified_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE capacity_claims (
    device_key TEXT NOT NULL REFERENCES shared_capacity(device_key),
    claim_key TEXT NOT NULL,
    node_key TEXT NOT NULL,
    units BIGINT NOT NULL CHECK (units > 0),
    PRIMARY KEY (device_key, claim_key, node_key)
);

CREATE TABLE capacity_waiters (
    pool_key TEXT NOT NULL,
    claim_key TEXT NOT NULL,
    priority INTEGER NOT NULL,
    queued_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (pool_key, claim_key)
);
CREATE INDEX capacity_waiters_expiry ON capacity_waiters(expires_at);

DO $$
DECLARE
  ledger regclass := 'schema_migrations'::regclass;
  baseline text;
BEGIN
  CREATE SCHEMA harness_compat_0046;
  FOREACH baseline IN ARRAY ARRAY['0041_action_recovery_compat', '0044_compensation_work_claim', '0045_legacy_runtime_schema_views', '0046_compensation_scheduler_retirement'] LOOP
    EXECUTE format($view$
      CREATE OR REPLACE VIEW %1$I.schema_migrations AS
      SELECT DISTINCT version, applied_at FROM %2$s
      WHERE version <= %3$L
        AND (SELECT max(version) FROM %2$s) = '0047_gpu_placement'
    $view$, 'harness_compat_' || left(baseline, 4), ledger, baseline);
  END LOOP;
END $$;
