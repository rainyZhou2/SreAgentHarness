package migrations

import (
	"context"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5"
)

// Compare against the same server's interpretation of the embedded SQL. The
// reference schema lives only until the savepoint rolls back.
func reconcileSchema(ctx context.Context, tx pgx.Tx, body string) error {
	reference, err := tx.Begin(ctx)
	if err != nil {
		return err
	}
	if _, err := reference.Exec(ctx, `CREATE SCHEMA harness_baseline_check; SET LOCAL search_path=harness_baseline_check,pg_temp`); err != nil {
		return err
	}
	if _, err := reference.Exec(ctx, createLedger+";"+body); err != nil {
		return err
	}
	want, err := catalog(ctx, reference)
	if err != nil {
		return err
	}
	var approvalBody string
	if err := reference.QueryRow(ctx, `SELECT prosrc FROM pg_catalog.pg_proc
 WHERE oid='approve_compensation_scheduler_retirement()'::regprocedure`).Scan(&approvalBody); err != nil {
		return err
	}
	if err := reference.Rollback(ctx); err != nil {
		return err
	}
	// Replace the former function-level tenant setting without changing ownership or grants.
	var approvalDDL string
	if err := tx.QueryRow(ctx, `SELECT pg_catalog.format(
 'CREATE OR REPLACE FUNCTION %I.approve_compensation_scheduler_retirement() RETURNS boolean
 LANGUAGE plpgsql SECURITY DEFINER SET search_path TO pg_catalog, %I, pg_temp AS %L',
 current_schema(),current_schema(),$1::text)`, approvalBody).Scan(&approvalDDL); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, approvalDDL); err != nil {
		return err
	}
	got, err := catalog(ctx, tx)
	if err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(want)) {
		if got[key] != want[key] {
			return fmt.Errorf("incompatible or missing %s", key)
		}
	}
	return nil
}

func catalog(ctx context.Context, tx pgx.Tx) (map[string]string, error) {
	rows, err := tx.Query(ctx, `
 WITH relations AS (
  SELECT * FROM pg_class WHERE relnamespace=current_schema()::regnamespace
    AND relkind IN ('r','v','S')
 ), objects AS (
  SELECT 'relation '||relname AS key, jsonb_build_array(relkind,relpersistence,relrowsecurity,relforcerowsecurity,
    (SELECT count(*) FROM pg_trigger WHERE tgrelid=relations.oid AND NOT tgisinternal),
    (SELECT count(*) FROM pg_policy WHERE polrelid=relations.oid),
    CASE WHEN relkind='S' THEN (SELECT to_jsonb(s)-'seqrelid' FROM pg_sequence s WHERE s.seqrelid=relations.oid) END,
    CASE WHEN relkind='v' THEN pg_get_viewdef(oid) END) AS definition FROM relations
  UNION ALL
  SELECT 'columns '||r.relname, jsonb_agg(jsonb_build_array(a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
    a.attgenerated,a.attidentity,a.attcollation,pg_get_expr(d.adbin,d.adrelid)) ORDER BY a.attnum)
    FROM relations r JOIN pg_attribute a ON r.oid=a.attrelid LEFT JOIN pg_attrdef d ON d.adrelid=r.oid AND d.adnum=a.attnum
    WHERE a.attnum>0 AND NOT a.attisdropped GROUP BY r.relname
  UNION ALL
  SELECT 'constraints '||r.relname, jsonb_agg(jsonb_build_array(c.conname,pg_get_constraintdef(c.oid),c.convalidated) ORDER BY c.conname)
    FROM relations r JOIN pg_constraint c ON c.conrelid=r.oid GROUP BY r.relname
  UNION ALL
  SELECT 'index '||i.indexrelid::regclass, jsonb_build_array(i.indisvalid,i.indisready,
    replace(pg_get_indexdef(i.indexrelid),' ON '||quote_ident(current_schema())||'.',' ON '))
    FROM relations r JOIN pg_index i ON i.indrelid=r.oid
  UNION ALL
  SELECT 'policies '||r.relname, jsonb_agg(jsonb_build_array(p.polname,p.polcmd,p.polpermissive,p.polroles,
    pg_get_expr(p.polqual,r.oid),pg_get_expr(p.polwithcheck,r.oid)) ORDER BY p.polname)
    FROM relations r JOIN pg_policy p ON p.polrelid=r.oid GROUP BY r.relname
  UNION ALL
  SELECT 'triggers '||r.relname, jsonb_agg(jsonb_build_array(t.tgenabled,pg_get_triggerdef(t.oid,true)) ORDER BY t.tgname)
    FROM relations r JOIN pg_trigger t ON t.tgrelid=r.oid AND NOT t.tgisinternal GROUP BY r.relname
  UNION ALL
  SELECT 'function '||p.oid::regprocedure, jsonb_build_array(p.prosrc,p.prolang,p.provolatile,p.prosecdef,p.prorettype,
    array_replace(p.proconfig,format('search_path=pg_catalog, %I, pg_temp',current_schema()),'<canonical>'),
    CASE WHEN p.prosecdef THEN EXISTS(SELECT FROM aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) WHERE grantee=0) END)
    FROM pg_proc p WHERE p.pronamespace=current_schema()::regnamespace
 ) SELECT key,definition::text FROM objects ORDER BY key`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var name, def string
		if err := rows.Scan(&name, &def); err != nil {
			return nil, err
		}
		out[name] = def
	}
	return out, rows.Err()
}
