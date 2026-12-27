package experiment

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	_ "modernc.org/sqlite"
)

var errConflict = errors.New("stale, conflicting or indeterminate operation")

// The observer serializes operations on a single volume. Pending receipts
// survive loss of the process so an interrupted replay is never reissued.
type ledger struct{ db *sql.DB }

func openLedger(ctx context.Context, path string) (ledger, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return ledger{}, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS receipts_v1 (
 key TEXT PRIMARY KEY, request_hash TEXT NOT NULL, fence INTEGER NOT NULL,
 result BLOB, created_at INTEGER NOT NULL DEFAULT (unixepoch()))`)
	if err != nil {
		return ledger{}, errors.Join(err, db.Close())
	}
	return ledger{db}, nil
}

func (l ledger) reserve(ctx context.Context, key, hash string, fence int64, refresh bool) (json.RawMessage, bool, error) {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	var prior string
	var high int64
	var result []byte
	err = tx.QueryRowContext(ctx, "SELECT request_hash,fence,result FROM receipts_v1 WHERE key=?", key).Scan(&prior, &high, &result)
	run := false
	switch {
	case errors.Is(err, sql.ErrNoRows):
		run = true
		_, err = tx.ExecContext(ctx, "INSERT INTO receipts_v1(key,request_hash,fence) VALUES (?,?,?)", key, hash, fence)
	case err != nil:
		return nil, false, err
	case prior != hash || high > fence || len(result) == 0:
		return nil, false, errConflict
	case high == fence:
		return result, false, nil
	default:
		run = refresh
		_, err = tx.ExecContext(ctx, "UPDATE receipts_v1 SET fence=?, result=CASE WHEN ? THEN NULL ELSE result END WHERE key=?", fence, refresh, key)
	}
	if err != nil {
		return nil, false, err
	}
	return result, run, tx.Commit()
}

func (l ledger) finish(ctx context.Context, key string, fence int64, data []byte) error {
	res, err := l.db.ExecContext(ctx, "UPDATE receipts_v1 SET result=? WHERE key=? AND fence=? AND result IS NULL", data, key, fence)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n != 1 {
		return errors.Join(err, errConflict)
	}
	return nil
}
