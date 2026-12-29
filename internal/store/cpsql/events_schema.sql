ALTER TABLE event_inbox ADD COLUMN lease_owner TEXT;
ALTER TABLE event_inbox ADD COLUMN lease_epoch INTEGER NOT NULL DEFAULT 0
    CHECK (typeof(lease_epoch) = 'integer' AND lease_epoch >= 0);
ALTER TABLE event_inbox ADD COLUMN lease_until INTEGER CHECK ((lease_owner IS NULL) = (lease_until IS NULL));
ALTER TABLE event_inbox ADD COLUMN next_attempt_at INTEGER;
ALTER TABLE event_inbox ADD COLUMN canonical_digest TEXT;
ALTER TABLE event_inbox ADD COLUMN routing_version TEXT;

CREATE INDEX idx_event_inbox_due ON event_inbox
    (COALESCE(lease_until, next_attempt_at, received_at), received_at, id)
    WHERE processing_state IN ('NEW','FAILED');
CREATE INDEX idx_event_inbox_pending_scope ON event_inbox (tenant_id, source, received_at)
    WHERE processing_state IN ('NEW','FAILED');

CREATE TABLE event_intake_windows (
    tenant_id TEXT NOT NULL,
    source TEXT NOT NULL,
    window_start INTEGER NOT NULL,
    events INTEGER NOT NULL CHECK (events >= 0),
    bytes INTEGER NOT NULL CHECK (bytes >= 0),
    PRIMARY KEY (tenant_id, source)
);

ALTER TABLE work_correlations ADD COLUMN storm TEXT;
