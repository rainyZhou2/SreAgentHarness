SET LOCAL lock_timeout = '3s';

CREATE FUNCTION invalidate_inserted_event_coverage() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE event_source_coverage AS c
       SET covered_from = NULL, covered_through = NULL,
           invalidated_through = GREATEST(c.invalidated_through, c.covered_through)
      FROM inserted_events AS e
     WHERE c.tenant_id = e.tenant_id AND c.source = e.source
       AND e.occurred_at BETWEEN c.covered_from AND c.covered_through;
    RETURN NULL;
END $$;

DROP TRIGGER event_inbox_coverage_changes ON event_inbox;

CREATE TRIGGER event_inbox_coverage_changes AFTER DELETE ON event_inbox
    FOR EACH ROW EXECUTE FUNCTION maintain_event_source_coverage();

CREATE TRIGGER event_inbox_coverage_insert AFTER INSERT ON event_inbox
    REFERENCING NEW TABLE AS inserted_events
    FOR EACH STATEMENT EXECUTE FUNCTION invalidate_inserted_event_coverage();
