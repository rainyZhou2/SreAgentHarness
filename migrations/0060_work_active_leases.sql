CREATE INDEX idx_work_active_leases ON agent_works (lease_until, queue, tenant_id)
    WHERE lease_until IS NOT NULL;
