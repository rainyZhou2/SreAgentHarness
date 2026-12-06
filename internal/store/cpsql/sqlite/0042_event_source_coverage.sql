CREATE TABLE event_source_coverage (
  tenant_id TEXT NOT NULL,
  source TEXT NOT NULL,
  authority TEXT NOT NULL DEFAULT '',
  covered_from INTEGER,
  covered_through INTEGER,
  invalidated_through INTEGER,
  PRIMARY KEY (tenant_id, source),
  CHECK ((covered_from IS NULL) = (covered_through IS NULL)),
  CHECK (covered_from <= covered_through)
);

CREATE TRIGGER event_inbox_coverage_insert
  AFTER INSERT ON event_inbox FOR EACH ROW
BEGIN
  UPDATE event_source_coverage SET covered_from=NULL, covered_through=NULL,
    invalidated_through=CASE WHEN invalidated_through>covered_through THEN invalidated_through ELSE covered_through END
    WHERE tenant_id=NEW.tenant_id AND source=NEW.source
      AND NEW.occurred_at BETWEEN covered_from AND covered_through;
END;

CREATE TRIGGER event_inbox_coverage_delete
  AFTER DELETE ON event_inbox FOR EACH ROW
BEGIN
  INSERT INTO event_source_coverage (tenant_id, source, invalidated_through)
    VALUES (OLD.tenant_id, OLD.source, OLD.occurred_at)
    ON CONFLICT (tenant_id, source) DO UPDATE SET invalidated_through=CASE
      WHEN event_source_coverage.invalidated_through>excluded.invalidated_through THEN event_source_coverage.invalidated_through
      ELSE excluded.invalidated_through END;
END;

CREATE INDEX idx_event_inbox_source_type_time ON event_inbox (tenant_id,source,event_type,occurred_at);
