CREATE TABLE event_source_coverage (
  tenant_id TEXT NOT NULL,
  source TEXT NOT NULL,
  authority TEXT NOT NULL DEFAULT '',
  covered_from TIMESTAMPTZ,
  covered_through TIMESTAMPTZ,
  invalidated_through TIMESTAMPTZ,
  PRIMARY KEY (tenant_id, source),
  CHECK ((covered_from IS NULL) = (covered_through IS NULL)),
  CHECK (covered_from <= covered_through)
);

ALTER TABLE event_source_coverage ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_source_coverage FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON event_source_coverage
  USING (harness_tenant_visible(tenant_id))
  WITH CHECK (harness_tenant_visible(tenant_id));

CREATE FUNCTION maintain_event_source_coverage() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    INSERT INTO event_source_coverage (tenant_id, source, invalidated_through)
      VALUES (OLD.tenant_id, OLD.source, OLD.occurred_at)
      ON CONFLICT (tenant_id, source) DO UPDATE SET invalidated_through=GREATEST(
        event_source_coverage.invalidated_through, excluded.invalidated_through);
    RETURN OLD;
  END IF;
  UPDATE event_source_coverage SET covered_from=NULL, covered_through=NULL,
      invalidated_through=GREATEST(invalidated_through, covered_through)
    WHERE tenant_id=NEW.tenant_id AND source=NEW.source
      AND NEW.occurred_at BETWEEN covered_from AND covered_through;
  RETURN NEW;
END $$;

CREATE TRIGGER event_inbox_coverage_changes
  AFTER INSERT OR DELETE ON event_inbox FOR EACH ROW
  EXECUTE FUNCTION maintain_event_source_coverage();

CREATE INDEX idx_event_inbox_source_type_time ON event_inbox (tenant_id,source,event_type,occurred_at);
