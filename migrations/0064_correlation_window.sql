SET LOCAL lock_timeout = '3s';

CREATE INDEX idx_work_event_window ON work_events (tenant_id, work_id, type, occurred_at)
    WHERE type IN ('work.event_attached', 'work.events_throttled');

ALTER TABLE work_correlations ALTER COLUMN hits TYPE bigint;
