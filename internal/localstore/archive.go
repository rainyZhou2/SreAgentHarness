package localstore

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"go-sre-harness/internal/domain"
)

const (
	archiveEventsPerBlock = 256
	archiveBlockBytes     = 4 << 20
	MaxArchiveEvents      = 10000
	archiveOrder          = `rtrim(json_extract(data,'$.committed_at'),'Z')||char(1)||id`
	hotEvents             = `kind='event' AND json_extract(data,'$.archive') IS NULL`
)

type ArchiveReport struct {
	Events        int
	Blocks        int
	OriginalBytes int64
	StoredBytes   int64
	DryRun        bool
}

func migrateArchives(ctx context.Context, tx *sql.Tx, _ string) error {
	_, err := tx.ExecContext(ctx, `
 CREATE TABLE IF NOT EXISTS event_archives(block INTEGER PRIMARY KEY,body BLOB NOT NULL,digest BLOB NOT NULL);
 DROP INDEX IF EXISTS event_identity;
 CREATE UNIQUE INDEX event_identity ON objects(json_extract(data,'$.event_id')) WHERE kind='event';
 CREATE INDEX IF NOT EXISTS archived_refs ON objects(json_extract(data,'$.archive'),json_extract(data,'$.offset')) WHERE kind='event' AND json_extract(data,'$.archive') IS NOT NULL;
 CREATE INDEX IF NOT EXISTS hot_events ON objects(`+archiveOrder+`) WHERE `+hotEvents)
	return err
}

type eventRef struct {
	ID     string `json:"event_id"`
	Block  int64  `json:"archive"`
	Offset int    `json:"offset"`
}

type archiveEntry struct {
	key     string
	sortKey string
	id      string
	data    []byte
}

func ArchiveEvents(ctx context.Context, db *sql.DB, before time.Time, limit int, dryRun bool) (ArchiveReport, error) {
	report := ArchiveReport{DryRun: dryRun}
	if before.IsZero() || limit < 1 || limit > MaxArchiveEvents {
		return report, errors.New("invalid archive range")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return report, err
	}
	defer tx.Rollback()
	after := ""
	for report.Events < limit {
		entries, err := nextBlock(ctx, tx, before, after, min(limit-report.Events, archiveEventsPerBlock))
		if err != nil {
			return ArchiveReport{}, err
		}
		if len(entries) == 0 {
			break
		}
		if err := writeBlock(ctx, tx, entries, &report); err != nil {
			return ArchiveReport{}, err
		}
		after = entries[len(entries)-1].sortKey
	}
	if !dryRun {
		if err := tx.Commit(); err != nil {
			return ArchiveReport{}, err
		}
	}
	return report, nil
}

func nextBlock(ctx context.Context, tx *sql.Tx, before time.Time, after string, limit int) ([]archiveEntry, error) {
	cutoff := before.UTC().Format(sqliteTimestamp)
	rows, err := tx.QueryContext(ctx, `
 SELECT e.sort_key,e.id,e.parent,e.seq,e.data,json_extract(r.data,'$.tenant_id'),json_extract(r.data,'$.last_event_seq')
 FROM (SELECT *,`+archiveOrder+` AS sort_key FROM objects INDEXED BY hot_events WHERE `+hotEvents+` AND sort_key>? AND sort_key<?) e
 CROSS JOIN objects r ON r.kind='run' AND r.id=e.parent
 WHERE json_extract(r.data,'$.status') IN ('COMPLETED','FAILED','CANCELLED')
 AND rtrim(json_extract(r.data,'$.updated_at'),'Z')<?
 ORDER BY e.sort_key LIMIT ?`, after, cutoff, cutoff, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []archiveEntry
	size := 0
	for rows.Next() {
		var entry archiveEntry
		var run domain.Run
		var seq int64
		if err := rows.Scan(&entry.sortKey, &entry.key, &run.ID, &seq, &entry.data, &run.TenantID, &run.LastEventSeq); err != nil {
			return nil, err
		}
		if len(entry.data)+size+1 > archiveBlockBytes {
			if len(entries) == 0 {
				return nil, errors.New("event exceeds archive block size")
			}
			break
		}
		var ev domain.Event
		if err := json.Unmarshal(entry.data, &ev); err != nil {
			return nil, err
		}
		if err := validateMigratedEvent(ev, run); err != nil {
			return nil, err
		}
		if seq != ev.Seq || seq > run.LastEventSeq || entry.key != eventCapKey(run.ID, seq) {
			return nil, errors.New("invalid archive event sequence")
		}
		entry.id = ev.ID
		entries = append(entries, entry)
		size += len(entry.data) + 1
	}
	return entries, rows.Err()
}

func writeBlock(ctx context.Context, tx *sql.Tx, entries []archiveEntry, report *ArchiveReport) error {
	var raw, body bytes.Buffer
	for _, e := range entries {
		raw.Write(e.data)
		raw.WriteByte('\n')
		report.OriginalBytes += int64(len(e.data))
	}
	digest := sha256.Sum256(raw.Bytes())
	gz := gzip.NewWriter(&body)
	if _, err := gz.Write(raw.Bytes()); err != nil {
		return err
	}
	if err := gz.Close(); err != nil {
		return err
	}
	var block int64
	if !report.DryRun {
		if err := tx.QueryRowContext(ctx, "INSERT INTO event_archives(body,digest) VALUES(?,?) RETURNING block", body.Bytes(), digest[:]).Scan(&block); err != nil {
			return err
		}
	}
	report.Blocks++
	report.StoredBytes += int64(body.Len() + len(digest))
	for i, e := range entries {
		ref, err := json.Marshal(eventRef{ID: e.id, Block: block, Offset: i})
		if err != nil {
			return err
		}
		report.StoredBytes += int64(len(ref))
		if !report.DryRun {
			result, err := tx.ExecContext(ctx, "UPDATE objects SET data=? WHERE id=? AND "+hotEvents, ref, e.key)
			if err != nil {
				return err
			}
			if n, err := result.RowsAffected(); err != nil || n != 1 {
				return errors.Join(err, errors.New("event changed during archive"))
			}
		}
		report.Events++
	}
	return nil
}

func readBlock(ctx context.Context, db *sql.DB, block int64) ([]json.RawMessage, error) {
	var body, digest []byte
	if err := db.QueryRowContext(ctx, "SELECT body,digest FROM event_archives WHERE block=?", block).Scan(&body, &digest); err != nil {
		return nil, fmt.Errorf("read event block %d: %w", block, err)
	}
	return decodeBlock(body, digest)
}

func decodeBlock(body, digest []byte) ([]json.RawMessage, error) {
	gz, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(gz, archiveBlockBytes+1))
	if err = errors.Join(err, gz.Close()); err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	if len(raw) > archiveBlockBytes || !bytes.Equal(sum[:], digest) {
		return nil, errors.New("invalid archive digest or size")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var out []json.RawMessage
	for {
		var event json.RawMessage
		err := decoder.Decode(&event)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if len(out) >= archiveEventsPerBlock {
			return nil, errors.New("too many events in archive block")
		}
		out = append(out, event)
	}
}

func ValidateArchives(ctx context.Context, db *sql.DB) error {
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM event_archives").Scan(&count); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `
 SELECT e.data,e.parent,e.seq,json_extract(r.data,'$.tenant_id'),a.body,a.digest
 FROM objects e INDEXED BY archived_refs
 LEFT JOIN objects r ON r.kind='run' AND r.id=e.parent
 LEFT JOIN event_archives a ON json_extract(e.data,'$.offset')=0 AND a.block=json_extract(e.data,'$.archive')
 WHERE e.kind='event' AND json_extract(e.data,'$.archive') IS NOT NULL
 ORDER BY json_extract(e.data,'$.archive'),json_extract(e.data,'$.offset')`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var block int64
	var events []json.RawMessage
	offset := 0
	for rows.Next() {
		var data, body, digest []byte
		var run, tenant string
		var seq int64
		if err := rows.Scan(&data, &run, &seq, &tenant, &body, &digest); err != nil {
			return err
		}
		var ref eventRef
		if err := json.Unmarshal(data, &ref); err != nil {
			return err
		}
		if ref.Block != block {
			if offset != len(events) || ref.Block <= 0 {
				return errors.New("incomplete archive references")
			}
			events, err = decodeBlock(body, digest)
			if err != nil {
				return err
			}
			block, offset = ref.Block, 0
			count--
		}
		if ref.Offset != offset || offset >= len(events) {
			return errors.New("invalid archive offset")
		}
		var ev domain.Event
		if err := json.Unmarshal(events[offset], &ev); err != nil {
			return err
		}
		if ev.ID == "" || ev.ID != ref.ID || ev.Seq != seq || ev.RunID != run || ev.TenantID != tenant {
			return errors.New("inconsistent archived event")
		}
		offset++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != 0 || offset != len(events) {
		return errors.New("unreferenced archived events")
	}
	return nil
}
