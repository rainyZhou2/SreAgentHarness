package localstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"go-sre-harness/internal/domain"
	contracts "go-sre-harness/internal/store"
)

const sqliteTimestamp = "2006-01-02T15:04:05.999999999"
const terminalCacheSize = 32
const activeRuns = "kind='run' AND json_extract(data,'$.status') NOT IN ('COMPLETED','FAILED','CANCELLED')"
const historyKinds = "'step','checkpoint','flow','flowinput','compact'"
const runOrder = "rtrim(json_extract(data,'$.created_at'),'Z') DESC,id DESC"

func migrateHistory(ctx context.Context, tx *sql.Tx, _ string) error {
	_, err := tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS runs_by_tenant ON objects(json_extract(data,'$.tenant_id'),`+runOrder+`) WHERE kind='run';
 CREATE INDEX IF NOT EXISTS scores_by_age ON objects(rtrim(json_extract(data,'$.score.scored_at'),'Z'),id) WHERE kind='reasoningscore';
 CREATE INDEX IF NOT EXISTS model_by_tenant ON objects(json_extract(data,'$.tenant_id'),rtrim(json_extract(data,'$.created_at'),'Z')) WHERE kind='modelreq';
 INSERT INTO objects(kind,id,parent,seq,data)
 SELECT 'modelattempt',json_extract(a.value,'$.id'),m.id,0,json_object('request_id',m.id)
 FROM objects m,json_each(m.data,'$.attempts') a WHERE m.kind='modelreq'
 ON CONFLICT(kind,id) DO NOTHING;
 CREATE INDEX IF NOT EXISTS feedback_by_run ON objects(parent,substr(id,1,instr(id,'/')-1)) WHERE kind='feedback';
 CREATE INDEX IF NOT EXISTS experiences_by_tenant ON objects(parent,rtrim(json_extract(data,'$.view.created_at'),'Z') DESC,id) WHERE kind='experience';
 CREATE INDEX IF NOT EXISTS turn_request ON objects(parent,json_extract(data,'$.client_request_id')) WHERE kind='turn';
 CREATE INDEX IF NOT EXISTS turn_session ON objects(json_extract(data,'$.session_id'),seq,id) WHERE kind='turn';
 CREATE INDEX IF NOT EXISTS live_runs ON objects(id) WHERE `+activeRuns+`;
 INSERT OR IGNORE INTO objects(kind,id,parent,seq,data)
 SELECT 'consolidation',id,json_extract(data,'$.tenant_id'),0,
 json_object('run_id',id,'tenant_id',json_extract(data,'$.tenant_id'),'status','PENDING','created_at',json_extract(data,'$.created_at'))
 FROM objects WHERE kind='run' AND json_extract(data,'$.status') IN ('COMPLETED','FAILED');
 CREATE INDEX IF NOT EXISTS consolidation_pending ON objects(rtrim(json_extract(data,'$.created_at'),'Z'),id)
 WHERE kind='consolidation' AND json_extract(data,'$.status')='PENDING'`)
	return err
}

func readObject[T any](ctx context.Context, db *sql.DB, kind, id string) (T, bool, error) {
	var v T
	var data []byte
	err := db.QueryRowContext(ctx, "SELECT data FROM objects WHERE kind=? AND id=?", kind, id).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return v, false, nil
	}
	if err != nil {
		return v, false, err
	}
	err = json.Unmarshal(data, &v)
	return v, err == nil, err
}

func visitObjects[T any](ctx context.Context, db *sql.DB, query string, visit func(T) bool, args ...any) error {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return err
		}
		var v T
		if err := json.Unmarshal(data, &v); err != nil {
			return err
		}
		if !visit(v) {
			return rows.Close()
		}
	}
	return rows.Err()
}

func (s *Store) runKeyLocked(ctx context.Context, tenant, key string) (string, error) {
	k := tenant + "/" + key
	if id, ok := s.runByKey[k]; ok {
		return id, nil
	}
	v, ok, err := readObject[struct {
		ID string `json:"run_id"`
	}](ctx, s.db, "runkey", k)
	if err != nil || !ok {
		return "", err
	}
	if err = s.ensureRunLocked(ctx, v.ID); err != nil {
		return "", err
	}
	if v.ID == "" || s.runs[v.ID].TenantID != tenant {
		return "", errors.New("invalid persisted run key")
	}
	return v.ID, nil
}

func (s *Store) ensureStepLocked(ctx context.Context, id string) error {
	if _, ok := s.steps[id]; ok {
		return nil
	}
	st, ok, err := readObject[domain.Step](ctx, s.db, "step", id)
	if err != nil || !ok {
		return err
	}
	return s.ensureRunLocked(ctx, st.RunID)
}

func (s *Store) ensureRunLocked(ctx context.Context, id string) error {
	if _, ok := s.runs[id]; ok {
		return nil
	}
	r, ok, err := readObject[domain.Run](ctx, s.db, "run", id)
	if err != nil || !ok {
		return err
	}
	if r.ID != id || !r.Status.Terminal() {
		return errors.New("invalid archived run")
	}
	rows, err := s.db.QueryContext(ctx, `SELECT kind,id,data FROM objects WHERE parent=? AND kind IN (`+historyKinds+`)
 UNION ALL SELECT kind,id,data FROM objects WHERE kind='turn' AND id=?
 UNION ALL SELECT kind,id,data FROM (SELECT * FROM objects WHERE kind IN ('memhit','outputrev') AND parent IN (SELECT id FROM objects WHERE kind='step' AND parent=?) ORDER BY seq,id)`, id, deref(r.TurnID), id)
	if err != nil {
		return err
	}
	defer rows.Close()
	// Decode into a private set so corrupt history cannot overwrite active execution state.
	staged := Store{workingSet: workingSet{
		turns: map[string]domain.Turn{}, steps: map[string]domain.Step{},
		memHits: map[string][]memoryHitRec{}, outputRevs: map[string][]contracts.OutputRevision{},
		compactions: map[string]compactRec{}, checkpoints: map[string]checkpointRec{},
		flows: map[string]domain.FlowSnapshot{}, flowInputs: map[string]flowInput{},
	}}
	for rows.Next() {
		var kind, key string
		var data []byte
		if err := rows.Scan(&kind, &key, &data); err != nil {
			return err
		}
		if err := staged.loadObject(kind, key, data); err != nil {
			return err
		}
		valid := false
		switch kind {
		case "turn":
			valid = staged.turns[key].RunID != nil && *staged.turns[key].RunID == id
		case "compact":
			valid = staged.compactions[key].RunID == id
		case "memhit", "outputrev":
			valid = true
		case "step":
			valid = staged.steps[key].RunID == id
		case "checkpoint":
			valid = staged.checkpoints[key].RunID == id
		case "flow":
			valid = key == id && staged.flows[key].RunID == id
		case "flowinput":
			valid = staged.flowInputs[key].RunID == id

		}
		if !valid {
			return errors.New("inconsistent run history")
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for k := range staged.memHits {
		if staged.steps[k].RunID != id {
			return errors.New("inconsistent memory hit")
		}
	}
	for k := range staged.outputRevs {
		if staged.steps[k].RunID != id {
			return errors.New("inconsistent revision")
		}
	}
	s.runs[id] = r
	maps.Copy(s.steps, staged.steps)
	maps.Copy(s.turns, staged.turns)
	maps.Copy(s.compactions, staged.compactions)
	maps.Copy(s.memHits, staged.memHits)
	maps.Copy(s.outputRevs, staged.outputRevs)
	maps.Copy(s.checkpoints, staged.checkpoints)
	maps.Copy(s.flowInputs, staged.flowInputs)
	maps.Copy(s.flows, staged.flows)

	s.retainTerminal(id)
	return nil
}

func (s *Store) retainTerminal(id string) {
	if i := slices.Index(s.recent, id); i >= 0 {
		s.recent = slices.Delete(s.recent, i, i+1)
	}
	if !s.runs[id].Status.Terminal() {
		return
	}
	s.recent = append(s.recent, id)
	if len(s.recent) <= terminalCacheSize {
		return
	}
	old := s.recent[0]
	s.recent = s.recent[1:]
	if !s.runs[old].Status.Terminal() {
		return
	}
	if turn := s.runs[old].TurnID; turn != nil {
		delete(s.turns, *turn)
	}
	delete(s.runs, old)
	delete(s.flows, old)

	for k, v := range s.steps {
		if v.RunID == old {
			delete(s.steps, k)
			delete(s.compactions, k)
			delete(s.memHits, k)
			delete(s.outputRevs, k)
		}
	}
	for k, v := range s.checkpoints {
		if v.RunID == old {
			delete(s.checkpoints, k)
		}
	}
	for k, v := range s.flowInputs {
		if v.RunID == old {
			delete(s.flowInputs, k)
		}
	}
	for k, v := range s.runByKey {
		if v == old {
			delete(s.runByKey, k)
		}
	}
}
