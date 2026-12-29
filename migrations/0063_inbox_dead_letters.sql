CREATE INDEX idx_event_inbox_dead ON event_inbox (received_at)
    WHERE processing_state = 'DEAD';
