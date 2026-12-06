CREATE FUNCTION restrict_compensation_work_claim() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.lease_owner IS NOT NULL
    AND (NEW.lease_owner IS DISTINCT FROM OLD.lease_owner OR NEW.lease_until IS DISTINCT FROM OLD.lease_until)
    AND current_setting('harness.compensation_work_claim', true) IS DISTINCT FROM 'on'
    AND EXISTS (
      SELECT 1 FROM work_actions a
      WHERE a.tenant_id = NEW.tenant_id AND a.work_id = NEW.id AND a.generation = NEW.generation
        AND a.state IN ('WAITING_APPROVAL', 'READY', 'DISPATCHED', 'EFFECT_UNKNOWN', 'APPLIED', 'VERIFYING', 'MANUAL_RECOVERY')
        AND nullif(a.record->>'restore_effect_key', '') IS NOT NULL
    )
  THEN
    RETURN NULL;
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER compensation_work_claim
BEFORE UPDATE OF lease_owner, lease_until ON agent_works
FOR EACH ROW EXECUTE FUNCTION restrict_compensation_work_claim();
