CREATE INDEX idx_work_actions_recovery ON work_actions (updated_at, tenant_id, id)
    WHERE state IN ('DISPATCHED','EFFECT_UNKNOWN','APPLIED','VERIFYING');
