ALTER TABLE work_actions ADD COLUMN review_until INTEGER;
CREATE INDEX idx_work_actions_review ON work_actions (tenant_id, id) WHERE state = 'WAITING_APPROVAL';
