package migrations

import "testing"

func TestInboxCoverageOnlyInvalidatesInsertedRowsInWindow(t *testing.T) {
	db := freshDB(t)
	ctx := t.Context()
	if err := Apply(ctx, db); err != nil {
		t.Fatal(err)
	}
	const insert = `INSERT INTO event_inbox(id,tenant_id,source,external_event_id,event_type,subject_ref,envelope,occurred_at,observed_at,received_at,updated_at)
		SELECT gen_random_uuid(),tenant,source,event,'signal','api','{}',ts::timestamptz,now(),now(),now()
		FROM (VALUES `
	const conflict = `) AS batch(tenant,source,event,ts)
		ON CONFLICT(tenant_id,source,external_event_id) DO NOTHING`
	exec := func(sql string) {
		t.Helper()
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(insert + `('a','x','seen','2026-03-02')` + conflict)
	exec(`INSERT INTO event_source_coverage(tenant_id,source,covered_from,covered_through)
		SELECT tenant,source,'2026-03-01','2026-03-03' FROM (VALUES ('a','x'),('a','y'),('b','x')) AS scopes(tenant,source)`)
	exec(insert + `('a','x','seen','2026-03-02'), ('a','x','before','2026-02-28'), ('a','x','after','2026-03-04'),
		('a','y','first','2026-03-01'), ('a','y','another','2026-03-02'), ('b','x','last','2026-03-03')` + conflict)
	var valid, invalid int
	err := db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE tenant_id='a' AND source='x' AND covered_through='2026-03-03'),
		count(*) FILTER (WHERE covered_from IS NULL AND invalidated_through='2026-03-03') FROM event_source_coverage`).Scan(&valid, &invalid)
	if err != nil || valid != 1 || invalid != 2 {
		t.Fatal(valid, invalid, err)
	}
	exec(`DELETE FROM event_inbox WHERE tenant_id='a' AND source='x' AND external_event_id='after'`)
	var deleted, statement bool
	if err := db.QueryRow(ctx, `SELECT invalidated_through='2026-03-04' FROM event_source_coverage WHERE tenant_id='a' AND source='x'`).Scan(&deleted); err != nil || !deleted {
		t.Fatal(deleted, err)
	}
	if err := db.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='event_inbox'::regclass AND tgnewtable IS NOT NULL AND (tgtype & 1)=0)`).Scan(&statement); err != nil || !statement {
		t.Fatal("coverage still runs per row", err)
	}
}
