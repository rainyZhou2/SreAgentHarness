package trialstore

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"go-sre-harness/internal/localdb"
)

//go:embed schema.sql
var schema string

type Trial struct {
	ID, Group, Case, Variant string
	Repeat                   int
}

type Experiment struct {
	ID, Digest          string
	Manifest, PublicKey []byte
	Trials              []Trial
}

type Revision struct {
	Experiment, Digest, ManifestDigest string
	Signature, Probes, Report          []byte
	Effects                            map[string]*bool
}

func Create(ctx context.Context, path string, exp Experiment) (err error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(abs, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	db, err := localdb.Open(abs, localdb.Limits{})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, schema); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO experiments(id,digest,manifest,public_key) VALUES(?,?,?,?)", exp.ID, exp.Digest, exp.Manifest, exp.PublicKey); err != nil {
		return err
	}
	stmt, err := tx.PrepareContext(ctx, "INSERT INTO trials VALUES(?,?,?,?,?)")
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, t := range exp.Trials {
		if _, err = stmt.ExecContext(ctx, t.ID, t.Group, t.Case, t.Variant, t.Repeat); err != nil {
			return fmt.Errorf("seal trial: %w", err)
		}
	}
	return tx.Commit()
}

type Ledger struct{ db *sql.DB }

func Open(ctx context.Context, path string) (*Ledger, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	st, err := os.Lstat(abs)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nil, errors.New("expected private regular evaluation database")
	}
	db, err := localdb.Open(abs, localdb.Limits{})
	if err != nil {
		return nil, err
	}
	var version int
	if err = db.QueryRowContext(ctx, "PRAGMA application_id").Scan(&version); err != nil || version != 0x53524531 {
		return nil, errors.Join(err, errors.New("invalid trial archive"), db.Close())
	}
	return &Ledger{db}, nil
}

func (l *Ledger) Close() error { return l.db.Close() }

func (l *Ledger) PublicKey(ctx context.Context, experiment, digest string) ([]byte, error) {
	var key []byte
	err := l.db.QueryRowContext(ctx, "SELECT public_key FROM experiments WHERE id=? AND digest=?", experiment, digest).Scan(&key)
	return key, err
}

func (l *Ledger) Append(ctx context.Context, r Revision) (int, error) {
	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var id int
	err = tx.QueryRowContext(ctx, `INSERT INTO trial_verdict_revisions(experiment,seal,digest,signature,probes,report,previous)
  VALUES(?,?,?,?,?,?,(SELECT digest FROM trial_verdict_revisions ORDER BY revision DESC LIMIT 1))
  ON CONFLICT(digest) DO NOTHING RETURNING revision`, r.Experiment, r.ManifestDigest, r.Digest, r.Signature, r.Probes, r.Report).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, "SELECT revision FROM trial_verdict_revisions WHERE digest=? AND revision=(SELECT max(revision) FROM trial_verdict_revisions) AND report=?", r.Digest, r.Report).Scan(&id)
		if err != nil {
			return 0, fmt.Errorf("obsolete or changed verdict: %w", err)
		}
		return id, nil
	}
	if err != nil {
		return 0, err
	}
	stmt, err := tx.PrepareContext(ctx, "INSERT INTO trial_effects VALUES(?,?,?)")
	if err != nil {
		return 0, err
	}
	defer stmt.Close()
	for trial, effect := range r.Effects {
		if _, err = stmt.ExecContext(ctx, id, trial, effect); err != nil {
			return 0, err
		}
	}
	return id, tx.Commit()
}
