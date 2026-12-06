CREATE FUNCTION set_legacy_reservation_generation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.work_generation = 0 AND NEW.resource = 'model_run'
     AND NEW.idempotency_key ~ ('^stage:' || NEW.work_id || ':g[0-9]{1,9}:') THEN
    NEW.work_generation := substring(NEW.idempotency_key FROM '^stage:[^:]+:g([0-9]{1,9}):')::INT;
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER legacy_reservation_generation
BEFORE INSERT OR UPDATE OF work_id, work_generation, resource, idempotency_key ON admission_reservations
FOR EACH ROW EXECUTE FUNCTION set_legacy_reservation_generation();

UPDATE admission_reservations
SET work_generation = substring(idempotency_key FROM '^stage:[^:]+:g([0-9]{1,9}):')::INT
WHERE work_generation = 0 AND resource = 'model_run'
  AND idempotency_key ~ ('^stage:' || work_id || ':g[0-9]{1,9}:');

CREATE INDEX idx_work_actions_recovery ON work_actions (updated_at, tenant_id, id)
    WHERE state IN ('DISPATCHED','EFFECT_UNKNOWN','APPLIED','VERIFYING');
