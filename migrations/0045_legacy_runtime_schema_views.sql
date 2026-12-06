DO $$
DECLARE
  ledger regclass := 'schema_migrations'::regclass;
  baseline text;
  compatibility_schema text;
BEGIN
  FOREACH baseline IN ARRAY ARRAY['0041_action_recovery_compat', '0044_compensation_work_claim'] LOOP
    compatibility_schema := 'harness_compat_' || left(baseline, 4);
    EXECUTE format('CREATE SCHEMA %I', compatibility_schema);
    EXECUTE format($view$
      CREATE VIEW %1$I.schema_migrations AS
      SELECT DISTINCT version, applied_at FROM %2$s
      WHERE version <= %3$L
        AND (SELECT max(version) FROM %2$s) = '0045_legacy_runtime_schema_views'
    $view$, compatibility_schema, ledger, baseline);
  END LOOP;
END $$;
