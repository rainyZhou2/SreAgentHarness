CREATE TABLE dispatch_epochs (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    epoch bigint NOT NULL CHECK (epoch > 0),
    frozen boolean NOT NULL,
    region text NOT NULL DEFAULT '',
    expires_at timestamptz,
    checkpoint_at timestamptz,
    build_sha text NOT NULL DEFAULT '',
    evidence_digest text NOT NULL DEFAULT '',
    target_uids text[] NOT NULL DEFAULT '{}',
    CHECK (region = '' OR (expires_at IS NOT NULL AND checkpoint_at IS NOT NULL
        AND build_sha <> '' AND evidence_digest ~ '^sha256:[a-f0-9]{64}$' AND cardinality(target_uids) > 0))
);

INSERT INTO dispatch_epochs(epoch,frozen) VALUES (1,false);
REVOKE ALL ON dispatch_epochs FROM PUBLIC;

CREATE FUNCTION guard_dispatch_epoch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.epoch <= OLD.epoch OR (OLD.region <> '' AND NEW.region = '') THEN
        RAISE EXCEPTION 'dispatch authority must advance';
    END IF;
    PERFORM pg_advisory_xact_lock(TG_RELID::bigint);
    RETURN NEW;
END
$$;

CREATE TRIGGER enforce_dispatch_epoch BEFORE UPDATE ON dispatch_epochs
FOR EACH ROW EXECUTE FUNCTION guard_dispatch_epoch();

CREATE FUNCTION guard_dispatch_intent() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    current_epoch dispatch_epochs%ROWTYPE;
BEGIN
    IF NEW.state <> 'DISPATCHED' OR (TG_OP = 'UPDATE' AND OLD.state = 'DISPATCHED') THEN
        RETURN NEW;
    END IF;
    PERFORM pg_advisory_xact_lock_shared('dispatch_epochs'::regclass::oid::bigint);
    SELECT * INTO STRICT current_epoch FROM dispatch_epochs;
    IF current_epoch.frozen OR (current_epoch.epoch > 1 AND
        (NEW.record::jsonb #>> '{dispatch_permit,epoch}')::bigint IS DISTINCT FROM current_epoch.epoch)
        OR (current_epoch.region <> '' AND
            (current_epoch.expires_at <= clock_timestamp()
             OR current_epoch.checkpoint_at < clock_timestamp() - interval '5 minutes'
             OR current_epoch.checkpoint_at > clock_timestamp()
             OR (NEW.record::jsonb #>> '{dispatch_permit,region}') IS DISTINCT FROM current_epoch.region
             OR (NEW.record::jsonb #>> '{dispatch_permit,build_sha}') IS DISTINCT FROM current_epoch.build_sha
             OR (NEW.record::jsonb ->> 'target_uid' = ANY(current_epoch.target_uids)) IS NOT TRUE)) THEN
        RAISE EXCEPTION 'dispatch authority unavailable';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER enforce_dispatch_intent BEFORE INSERT OR UPDATE OF state ON work_actions
FOR EACH ROW EXECUTE FUNCTION guard_dispatch_intent();
