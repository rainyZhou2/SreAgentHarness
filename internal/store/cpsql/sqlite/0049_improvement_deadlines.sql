ALTER TABLE agent_works ADD COLUMN improvement_due_at INTEGER;
UPDATE agent_works SET improvement_due_at=unixepoch(json_extract(goal, '$.deadline')) * 1000000
WHERE status NOT IN ('SUCCEEDED','FAILED','CANCELLED')
  AND CASE WHEN json_valid(goal) THEN json_extract(goal, '$.labels.improvement')='true'
    AND json_extract(goal, '$.labels.source_work')<>'' END;
CREATE INDEX agent_works_improvement_due ON agent_works(improvement_due_at,tenant_id,id)
    WHERE improvement_due_at IS NOT NULL AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED');
CREATE INDEX agent_works_source ON agent_works(tenant_id, CASE WHEN json_valid(goal) THEN json_extract(goal, '$.labels.source_work') ELSE 0 END, created_at DESC, id DESC)
    WHERE CASE WHEN json_valid(goal) THEN json_extract(goal, '$.labels.source_work') ELSE 0 END IS NOT NULL;
