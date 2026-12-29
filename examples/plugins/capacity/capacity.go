package capacity

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"

	"go-sre-harness/pkg/sdk"
)

const (
	target     = "sandbox://local/pool"
	uid        = "sandbox-pool-1"
	actionName = "sandbox.resize"
	argsSchema = `{"type":"object","properties":{"replicas":{"type":"integer","minimum":1,"maximum":1024}},"required":["replicas"],"additionalProperties":false}`
)

type Config struct {
	Tenant  string `json:"tenant"`
	Initial int    `json:"initial"`
	Limit   int    `json:"limit"`
}

type Sandbox struct {
	db       *sql.DB
	tenant   string
	draining atomic.Bool
}

func New(ctx context.Context, c Config) (*Sandbox, error) {
	if c.Tenant == "" || c.Initial < 1 || c.Initial > c.Limit || c.Limit > 1024 {
		return nil, errors.New("invalid sandbox scope or capacity")
	}
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err = db.ExecContext(ctx, `CREATE TABLE pool (replicas INTEGER, ceiling INTEGER, version INTEGER, epoch INTEGER, grant_json TEXT);
 CREATE TABLE receipts(effect_key TEXT PRIMARY KEY, intent TEXT NOT NULL, result TEXT NOT NULL, observed INTEGER NOT NULL, replicas INTEGER NOT NULL);`); err == nil {
		_, err = db.ExecContext(ctx, "INSERT INTO pool VALUES(?,?,1,0,'')", c.Initial, c.Limit)
	}
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return &Sandbox{db: db, tenant: c.Tenant}, nil
}

func (s *Sandbox) Drain(context.Context) error { s.draining.Store(true); return nil }
func (s *Sandbox) Stop(context.Context) error  { s.draining.Store(true); return s.db.Close() }

func (s *Sandbox) Extension() sdk.Component[sdk.WorkExtension] {
	return sdk.Component[sdk.WorkExtension]{Value: s, Lifecycle: sdk.LifecycleFuncs{OnDrain: s.Drain, OnStop: s.Stop}}
}
func (s *Sandbox) Actions() []sdk.ActionExecutor { return []sdk.ActionExecutor{s} }
func (s *Sandbox) MetricSources() map[string]sdk.MetricSource {
	return map[string]sdk.MetricSource{"sandbox": s}
}

func (s *Sandbox) Tool() sdk.Tool {
	return &sdk.FuncTool{Desc: sdk.ToolDescriptor{Name: "sandbox.capacity", Version: "1", Risk: sdk.RiskR0, Trust: "T2", Source: "plugin:sandbox", Description: "Read the isolated pool size and revision.", InputSchema: json.RawMessage(`{"type":"object","additionalProperties":false}`)},
		Fn: func(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
			var input map[string]json.RawMessage
			if s.draining.Load() || json.Unmarshal(args, &input) != nil || input == nil || len(input) != 0 {
				return nil, errors.New("sandbox unavailable or invalid input")
			}
			var replicas, version int
			if err := s.db.QueryRowContext(ctx, "SELECT replicas,version FROM pool").Scan(&replicas, &version); err != nil {
				return nil, err
			}
			return json.Marshal(map[string]any{"target": target, "uid": uid, "replicas": replicas, "version": strconv.Itoa(version)})
		}}
}

func (s *Sandbox) Descriptor() sdk.ActionDescriptor {
	return sdk.ActionDescriptor{Name: actionName, Version: "1", Risk: sdk.RiskR1, ResourceKinds: []string{"sandbox"}, InputSchema: json.RawMessage(argsSchema), IdempotencyMode: sdk.IdempotencyNative, VersionFact: "sandbox.version", BlastRadius: "single_resource", Timeout: 3 * time.Second}
}

func (s *Sandbox) desired(p sdk.ActionPlan) (int, error) {
	if s.draining.Load() || p.TenantID != s.tenant || p.ActionName != actionName || p.ActionVersion != "1" || p.TargetRef != target || p.TargetUID != uid || p.TargetVersion == "" || p.EffectKey == "" || p.Risk != sdk.RiskR1 || len(p.Args) > 256 {
		return 0, sdk.ErrActionNotApplied
	}
	var v map[string]int
	if json.Unmarshal(p.Args, &v) != nil || len(v) != 1 || v["replicas"] < 1 || v["replicas"] > 1024 {
		return 0, sdk.ErrActionNotApplied
	}
	sealed := p
	sealed.Seal()
	if sealed.EffectKey != p.EffectKey || sealed.IntentHash != p.IntentHash || sealed.ArgsHash != p.ArgsHash {
		return 0, sdk.ErrActionNotApplied
	}
	return v["replicas"], nil
}

func (s *Sandbox) Preflight(ctx context.Context, p sdk.ActionPlan) (sdk.ActionPreflight, error) {
	n, err := s.desired(p)
	if err != nil {
		return sdk.ActionPreflight{}, err
	}
	var ok bool
	err = s.db.QueryRowContext(ctx, "SELECT version=? AND ?<=ceiling AND abs(replicas-?)=1 FROM pool", p.TargetVersion, n, n).Scan(&ok)
	return sdk.ActionPreflight{Allowed: ok}, err
}

func (s *Sandbox) Inspect(ctx context.Context, p sdk.ActionPlan) (sdk.ActionInspection, error) {
	if _, err := s.desired(p); err != nil {
		return sdk.ActionInspection{}, err
	}
	var intent, result string
	err := s.db.QueryRowContext(ctx, "SELECT intent,result FROM receipts WHERE effect_key=?", p.EffectKey).Scan(&intent, &result)
	applied := err == nil
	if applied && intent != p.IntentHash {
		return sdk.ActionInspection{}, errors.New("receipt intent mismatch")
	}
	if !applied && !errors.Is(err, sql.ErrNoRows) {
		return sdk.ActionInspection{}, err
	}
	return sdk.ActionInspection{Applied: &applied, Detail: json.RawMessage(result)}, nil
}

func (s *Sandbox) QueryRange(ctx context.Context, q sdk.MetricQuery) (sdk.MetricResult, error) {
	if s.draining.Load() || q.TenantID != s.tenant || q.TargetRef != target || q.Query != "replicas" || q.Start.IsZero() || q.End.Before(q.Start) {
		return sdk.MetricResult{}, errors.New("invalid metric scope")
	}
	rows, err := s.db.QueryContext(ctx, "SELECT observed,replicas FROM receipts WHERE observed BETWEEN ? AND ? ORDER BY observed,rowid LIMIT 1001", q.Start.UnixNano(), q.End.UnixNano())
	if err != nil {
		return sdk.MetricResult{}, err
	}
	defer rows.Close()
	var out sdk.MetricResult
	for rows.Next() {
		var ns int64
		var count float64
		if err = rows.Scan(&ns, &count); err != nil {
			return sdk.MetricResult{}, err
		}
		if len(out.Samples) == 1000 {
			return sdk.MetricResult{}, fmt.Errorf("narrow the observation window")
		}
		out.Samples = append(out.Samples, sdk.MetricSample{T: time.Unix(0, ns).UTC(), V: count})
	}
	return out, rows.Err()
}
