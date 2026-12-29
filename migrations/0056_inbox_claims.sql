ALTER TABLE event_inbox
    ADD COLUMN lease_owner text,
    ADD COLUMN lease_epoch bigint NOT NULL DEFAULT 0 CHECK (lease_epoch >= 0),
    ADD COLUMN lease_until timestamptz,
    ADD COLUMN next_attempt_at timestamptz,
    ADD COLUMN canonical_digest text,
    ADD COLUMN routing_version text,
    ADD CONSTRAINT event_inbox_lease_pair CHECK ((lease_owner IS NULL) = (lease_until IS NULL));

CREATE INDEX idx_event_inbox_due ON event_inbox
    (COALESCE(lease_until, next_attempt_at, received_at), received_at, id)
    WHERE processing_state IN ('NEW','FAILED');
CREATE INDEX idx_event_inbox_pending_scope ON event_inbox (tenant_id, source, received_at)
    WHERE processing_state IN ('NEW','FAILED');

CREATE TABLE event_intake_windows (
    tenant_id text NOT NULL,
    source text NOT NULL,
    window_start timestamptz NOT NULL,
    events bigint NOT NULL CHECK (events >= 0),
    bytes bigint NOT NULL CHECK (bytes >= 0),
    PRIMARY KEY (tenant_id, source)
);
ALTER TABLE event_intake_windows ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_intake_windows FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON event_intake_windows USING (harness_tenant_visible(tenant_id))
    WITH CHECK (harness_tenant_visible(tenant_id));

ALTER TABLE work_correlations ADD COLUMN storm jsonb;
