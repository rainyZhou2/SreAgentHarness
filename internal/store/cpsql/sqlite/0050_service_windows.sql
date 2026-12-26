CREATE TABLE service_windows (
    tenant_id TEXT NOT NULL,
    service_ref TEXT NOT NULL,
    start_at INTEGER NOT NULL,
    payload TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    recorded_by TEXT NOT NULL,
    recorded_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, service_ref, start_at)
);
