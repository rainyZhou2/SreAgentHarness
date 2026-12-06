CREATE TABLE compensation_scheduler_gate (
  id BOOLEAN PRIMARY KEY CHECK (id),
  retirement_approved BOOLEAN NOT NULL DEFAULT FALSE
);

INSERT INTO compensation_scheduler_gate (id) VALUES (TRUE);

CREATE FUNCTION compensation_requires_scheduler(state TEXT, record JSONB) RETURNS BOOLEAN
LANGUAGE sql IMMUTABLE AS $$
  SELECT nullif(record->>'restore_effect_key', '') IS NOT NULL
    AND state NOT IN ('REJECTED', 'FAILED', 'VERIFIED', 'DEGRADED', 'COMPENSATED')
$$;

CREATE INDEX idx_guarded_compensation_unsettled ON work_actions (id)
  WHERE compensation_requires_scheduler(state, record);

CREATE FUNCTION fence_compensation_scheduler_retirement() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER AS $$
DECLARE
  approved BOOLEAN;
BEGIN
  IF NOT compensation_requires_scheduler(NEW.state, NEW.record) THEN
    RETURN NEW;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    IF compensation_requires_scheduler(OLD.state, OLD.record) THEN
      RETURN NEW;
    END IF;
  END IF;
  SELECT retirement_approved INTO STRICT approved
    FROM compensation_scheduler_gate WHERE id FOR SHARE;
  IF approved THEN
    RAISE EXCEPTION 'compatible compensation scheduler retirement approved'
      USING ERRCODE = '23514', CONSTRAINT = 'compensation_scheduler_retirement';
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER compensation_scheduler_retirement
AFTER INSERT OR UPDATE OF state, record ON work_actions
FOR EACH ROW EXECUTE FUNCTION fence_compensation_scheduler_retirement();

CREATE FUNCTION approve_compensation_scheduler_retirement() RETURNS BOOLEAN
LANGUAGE plpgsql SECURITY DEFINER SET app.tenant_id TO '' AS $$
DECLARE
  approved BOOLEAN;
BEGIN
  IF current_setting('transaction_isolation') <> 'read committed' THEN
    RAISE EXCEPTION 'scheduler retirement requires read committed isolation';
  END IF;
  SELECT retirement_approved INTO STRICT approved
    FROM compensation_scheduler_gate WHERE id FOR UPDATE;
  IF approved THEN
    RETURN TRUE;
  END IF;
  IF EXISTS (SELECT 1 FROM work_actions WHERE compensation_requires_scheduler(state, record)) THEN
    RETURN FALSE;
  END IF;
  UPDATE compensation_scheduler_gate SET retirement_approved = TRUE WHERE id;
  RETURN TRUE;
END $$;

REVOKE EXECUTE ON FUNCTION approve_compensation_scheduler_retirement() FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION fence_compensation_scheduler_retirement() FROM PUBLIC;

DO $$
DECLARE
  app_schema text := current_schema();
  ledger regclass := 'schema_migrations'::regclass;
  baseline text;
  compatibility_schema text;
BEGIN
  EXECUTE format('ALTER FUNCTION fence_compensation_scheduler_retirement() SET search_path TO pg_catalog, %I, pg_temp', app_schema);
  EXECUTE format('ALTER FUNCTION approve_compensation_scheduler_retirement() SET search_path TO pg_catalog, %I, pg_temp', app_schema);

  CREATE SCHEMA harness_compat_0045;
  FOREACH baseline IN ARRAY ARRAY['0041_action_recovery_compat', '0044_compensation_work_claim', '0045_legacy_runtime_schema_views'] LOOP
    compatibility_schema := 'harness_compat_' || left(baseline, 4);
    EXECUTE format($view$
      CREATE OR REPLACE VIEW %1$I.schema_migrations AS
      SELECT DISTINCT version, applied_at FROM %2$s
      WHERE version <= %3$L
        AND (SELECT max(version) FROM %2$s) = '0046_compensation_scheduler_retirement'
    $view$, compatibility_schema, ledger, baseline);
  END LOOP;
END $$;
