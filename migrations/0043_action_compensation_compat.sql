CREATE FUNCTION protect_action_compensation_binding() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'UPDATE' THEN
    IF nullif(OLD.record->>'restore_effect_key', '') IS NOT NULL AND (
      OLD.record->>'restore_effect_key' IS DISTINCT FROM NEW.record->>'restore_effect_key' OR
      OLD.record->>'compensates_id' IS DISTINCT FROM NEW.record->>'compensates_id'
    ) THEN
      RAISE EXCEPTION 'cannot replace an action compensation binding' USING ERRCODE = '23514';
    END IF;
  END IF;

  IF nullif(NEW.record->>'compensates_id', '') IS NOT NULL
    AND nullif(NEW.record->>'restore_effect_key', '') IS NULL THEN
    IF TG_OP = 'INSERT' THEN
      RAISE EXCEPTION 'new compensation requires a provider effect binding' USING ERRCODE = '23514';
    ELSIF NEW.state = 'DISPATCHED' AND OLD.state <> 'DISPATCHED' THEN
      RAISE EXCEPTION 'dispatching compensation requires a provider effect binding' USING ERRCODE = '23514';
    END IF;
  END IF;
  RETURN NEW;
END $$;

CREATE TRIGGER action_compensation_binding
BEFORE INSERT OR UPDATE OF state, record ON work_actions
FOR EACH ROW EXECUTE FUNCTION protect_action_compensation_binding();
