package capacity

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"go-sre-harness/pkg/sdk"
)

func (s *Sandbox) Promote(ctx context.Context, permit sdk.DispatchPermit) error {
	if s.draining.Load() || permit.Region == "" || permit.BuildSHA == "" || permit.EvidenceDigest == "" || permit.ExpiresAt == nil || !time.Now().Before(*permit.ExpiresAt) {
		return errors.New("invalid grant")
	}
	grant, err := json.Marshal(permit)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx, "UPDATE pool SET epoch=?,grant_json=? WHERE epoch<?", permit.Epoch, string(grant), permit.Epoch)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("stale grant")
	}
	return nil
}

func (s *Sandbox) Execute(ctx context.Context, p sdk.ActionPlan, key string) (json.RawMessage, error) {
	return s.apply(ctx, p, key, "", nil)
}

func (s *Sandbox) ExecuteFenced(ctx context.Context, p sdk.ActionPlan, key string, permit sdk.DispatchPermit) (json.RawMessage, error) {
	if permit.Region == "" || permit.ExpiresAt == nil {
		return nil, sdk.ErrActionNotApplied
	}
	encoded, err := json.Marshal(permit)
	if err != nil {
		return nil, err
	}
	return s.apply(ctx, p, key, string(encoded), permit.ExpiresAt)
}

func (s *Sandbox) apply(ctx context.Context, p sdk.ActionPlan, key, grant string, expiry *time.Time) (json.RawMessage, error) {
	replicas, err := s.desired(p)
	if err != nil || key != p.EffectKey {
		return nil, sdk.ErrActionNotApplied
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, errors.Join(sdk.ErrActionNotApplied, err)
	}
	defer tx.Rollback()
	var current string
	if err = tx.QueryRowContext(ctx, "SELECT grant_json FROM pool").Scan(&current); err != nil {
		return nil, err
	}
	if current != grant || expiry != nil && !time.Now().Before(*expiry) {
		return nil, sdk.ErrActionNotApplied
	}
	var intent, prior string
	err = tx.QueryRowContext(ctx, "SELECT intent,result FROM receipts WHERE effect_key=?", key).Scan(&intent, &prior)
	if err == nil {
		if intent != p.IntentHash {
			return nil, sdk.ErrActionNotApplied
		}
		return json.RawMessage(prior), nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var version int
	err = tx.QueryRowContext(ctx, `UPDATE pool SET replicas=?,version=version+1
  WHERE version=? AND ?<=ceiling AND abs(replicas-?)=1 AND version<=10000 AND grant_json=? RETURNING version`, replicas, p.TargetVersion, replicas, replicas, grant).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, sdk.ErrActionNotApplied
	}
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(map[string]any{"uid": uid, "effect_key": key, "version": version, "replicas": replicas})
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO receipts VALUES(?,?,?,?,?)", key, p.IntentHash, string(raw), time.Now().UnixNano(), replicas); err != nil {
		return nil, err
	}
	return raw, tx.Commit()
}
