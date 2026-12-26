CREATE TABLE incident_duties (
    tenant_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation > 0),
    state TEXT NOT NULL,
    next_at INTEGER,
    PRIMARY KEY (tenant_id, work_id),
    FOREIGN KEY (tenant_id, work_id) REFERENCES agent_works (tenant_id, id)
);
CREATE INDEX incident_duties_due ON incident_duties(next_at, tenant_id, work_id) WHERE next_at IS NOT NULL;
