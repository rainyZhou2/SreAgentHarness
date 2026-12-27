package localstore

import (
	"context"
	"database/sql"
	"strings"
	"unicode/utf8"
)

func migrateSearch(ctx context.Context, tx *sql.Tx, _ string) error {
	_, err := tx.ExecContext(ctx, `
 CREATE TABLE IF NOT EXISTS memory_keys (rowid INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, tenant TEXT NOT NULL);
 CREATE VIRTUAL TABLE IF NOT EXISTS memory_search USING fts5(body,tokenize='trigram');
 CREATE TRIGGER IF NOT EXISTS index_memory_insert AFTER INSERT ON objects WHEN new.kind='memory' BEGIN
 INSERT INTO memory_keys(id,tenant) VALUES(new.id,new.parent);
 INSERT INTO memory_search(rowid,body) SELECT rowid,coalesce(json_extract(new.data,'$.mem.title'),'')||char(10)||coalesce(json_extract(new.data,'$.mem.content'),'')||char(10)||coalesce(json_extract(new.data,'$.mem.subject'),'') FROM memory_keys WHERE id=new.id;
 END;
 CREATE TRIGGER IF NOT EXISTS index_memory_update AFTER UPDATE ON objects WHEN new.kind='memory' BEGIN
 UPDATE memory_keys SET tenant=new.parent WHERE id=new.id;
 UPDATE memory_search SET body=coalesce(json_extract(new.data,'$.mem.title'),'')||char(10)||coalesce(json_extract(new.data,'$.mem.content'),'')||char(10)||coalesce(json_extract(new.data,'$.mem.subject'),'') WHERE rowid=(SELECT rowid FROM memory_keys WHERE id=new.id);
 END;
 CREATE TRIGGER IF NOT EXISTS index_memory_delete AFTER DELETE ON objects WHEN old.kind='memory' BEGIN
 DELETE FROM memory_search WHERE rowid=(SELECT rowid FROM memory_keys WHERE id=old.id);
 DELETE FROM memory_keys WHERE id=old.id;
 END;
 INSERT OR IGNORE INTO memory_keys(id,tenant) SELECT id,parent FROM objects WHERE kind='memory';
 INSERT OR REPLACE INTO memory_search(rowid,body)
 SELECT k.rowid,coalesce(json_extract(o.data,'$.mem.title'),'')||char(10)||coalesce(json_extract(o.data,'$.mem.content'),'')||char(10)||coalesce(json_extract(o.data,'$.mem.subject'),'')
 FROM objects o JOIN memory_keys k ON k.id=o.id WHERE o.kind='memory';
 `)
	return err
}

// A nil result keeps the substring scorer for short terms, including CJK bigrams.
func (s *Store) searchMemory(ctx context.Context, tenant string, terms []string) (map[string]bool, error) {
	if len(terms) == 0 {
		return nil, nil
	}
	query := make([]string, 0, len(terms))
	for _, term := range terms {
		if utf8.RuneCountInString(term) < 3 || len(term) > 256 || strings.ContainsRune(term, 0) {
			return nil, nil
		}
		query = append(query, `"`+strings.ReplaceAll(term, `"`, `""`)+`"`)
	}
	rows, err := s.db.QueryContext(ctx, "SELECT k.id FROM memory_search f JOIN memory_keys k ON f.rowid=k.rowid WHERE memory_search MATCH ? AND k.tenant=? LIMIT 4097", strings.Join(query, " OR "), tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids[id] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(ids) > 4096 {
		return nil, nil
	}
	return ids, nil
}
