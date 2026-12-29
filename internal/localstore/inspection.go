package localstore

import (
	"context"
	"database/sql"
	"errors"

	"go-sre-harness/internal/domain"
)

// SQLite pins the snapshot on the attempt. Do not attribute an earlier
// attempt's manifest to the attempt whose output was committed.
func (s *Store) InspectionSteps(ctx context.Context, tenantID, runID string) ([]domain.Step, error) {
	steps, err := s.ListSteps(ctx, tenantID, runID)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]int, len(steps))
	for i, st := range steps {
		if st.CurrentAttempt > 0 {
			byID[st.ID] = i
		}
	}
	if len(byID) == 0 {
		return steps, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT json_extract(data,'$.step_id'), seq, json_extract(data,'$.snapshot_id')
 FROM objects WHERE parent=? AND kind='attempt' AND json_extract(data,'$.run_id')=?
 ORDER BY seq DESC LIMIT 1025`, runID, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for n := 0; rows.Next(); n++ {
		if n >= 1024 {
			return nil, errors.New("inspection attempt limit exceeded")
		}
		var id string
		var no int
		var snap sql.NullString
		if err := rows.Scan(&id, &no, &snap); err != nil {
			return nil, err
		}
		if i, ok := byID[id]; ok && steps[i].CurrentAttempt == no && snap.Valid {
			if steps[i].ContextSnapshotID != nil && *steps[i].ContextSnapshotID != snap.String {
				return nil, errors.New("ambiguous attempt snapshot")
			}
			steps[i].ContextSnapshotID = &snap.String
		}
	}
	return steps, rows.Err()
}
