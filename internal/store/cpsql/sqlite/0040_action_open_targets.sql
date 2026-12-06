CREATE INDEX idx_work_actions_open_lock_ref
    ON work_actions (tenant_id, json_extract(record, '$.lock_ref'))
    WHERE state IN ('DISPATCHED','EFFECT_UNKNOWN','MANUAL_RECOVERY','APPLIED','VERIFYING');

CREATE INDEX idx_work_actions_open_target_uid
    ON work_actions (tenant_id, json_extract(record, '$.target_uid'))
    WHERE state IN ('DISPATCHED','EFFECT_UNKNOWN','MANUAL_RECOVERY','APPLIED','VERIFYING');
