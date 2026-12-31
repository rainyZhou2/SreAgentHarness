CREATE TABLE event_inbox_audit (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    after_id uuid,
    through_id uuid,
    due_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((after_id IS NULL) = (through_id IS NULL) AND (after_id IS NULL OR after_id < through_id))
);

INSERT INTO event_inbox_audit DEFAULT VALUES;
ALTER TABLE event_inbox_audit ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_inbox_audit FORCE ROW LEVEL SECURITY;
CREATE POLICY audit_read ON event_inbox_audit FOR SELECT
    USING (nullif(current_setting('app.tenant_id', true), '') IS NULL);
CREATE POLICY audit_progress ON event_inbox_audit FOR UPDATE
    USING (nullif(current_setting('app.tenant_id', true), '') IS NULL)
    WITH CHECK (nullif(current_setting('app.tenant_id', true), '') IS NULL);
