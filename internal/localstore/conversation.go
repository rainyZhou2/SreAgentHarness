package localstore

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"go-sre-harness/internal/domain"
	contracts "go-sre-harness/internal/store"
)

func (s *Store) CreateSession(ctx context.Context, req domain.CreateSessionRequest) (domain.Session, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return createLocked(ctx, s, func() (domain.Session, bool, error) {
		if key := req.TenantID + "/" + req.IdempotencyKey; req.IdempotencyKey != "" {
			if id, ok := s.sessionKey[key]; ok {
				return s.sessions[id], false, nil
			}
		}
		sess := domain.Session{ID: newID(), TenantID: req.TenantID, CreatedBy: req.ActorID, Title: strptr(req.Title),
			ProfileID: req.ProfileID, ProfileVersion: req.ProfileVersion, Status: "ACTIVE",
			DefaultBranchID: newID(), IncidentID: req.IncidentID, CreatedAt: now()}
		br := domain.Branch{ID: sess.DefaultBranchID, SessionID: sess.ID, Version: 1}
		s.saveSession(sess)
		s.saveBranch(br)
		if req.IdempotencyKey != "" {
			key := req.TenantID + "/" + req.IdempotencyKey
			storeEntry(s.buf, s.sessionKey, key, sess.ID)
			s.put("sessionkey", key, req.TenantID, 0, sess.ID)
		}
		return sess, true, nil
	})
}

func (s *Store) GetSession(ctx context.Context, tenantID, sessionID string) (domain.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok || sess.TenantID != tenantID {
		return domain.Session{}, domain.ErrNotFound
	}
	return sess, nil
}

func (s *Store) ListSessions(ctx context.Context, tenantID string, f contracts.SessionFilter) ([]contracts.SessionSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.Status == "" {
		f.Status = "ACTIVE"
	}
	if f.Limit <= 0 {
		f.Limit = 50
	}
	var out []contracts.SessionSummary
	indices := make(map[string]int)
	for _, sess := range s.sessions {
		if sess.TenantID != tenantID || sess.Status != f.Status || (f.CreatedBy != "" && sess.CreatedBy != f.CreatedBy) {
			continue
		}
		if f.Query != "" && (sess.Title == nil || !strings.Contains(strings.ToLower(*sess.Title), strings.ToLower(f.Query))) {
			continue
		}
		indices[sess.ID] = len(out)
		out = append(out, contracts.SessionSummary{Session: sess, LastActivityAt: sess.CreatedAt})
	}
	err := visitObjects(ctx, s.db, `SELECT t.data FROM objects t JOIN objects sess ON sess.kind='session' AND sess.id=json_extract(t.data,'$.session_id') WHERE t.kind='turn' AND json_extract(sess.data,'$.tenant_id')=? ORDER BY t.seq,t.id`, func(t domain.Turn) bool {
		i, ok := indices[t.SessionID]
		if !ok {
			return true
		}
		summary := &out[i]
		summary.Turns++
		if t.CreatedAt.After(summary.LastActivityAt) {
			summary.LastActivityAt = t.CreatedAt
		}
		if t.Status == domain.TurnQueued || t.Status == domain.TurnRunning {
			summary.ActiveTurns++
		}
		if t.RunID != nil {
			summary.LatestRunID = *t.RunID
		}
		return true
	}, tenantID)
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].LastActivityAt.Equal(out[j].LastActivityAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].LastActivityAt.After(out[j].LastActivityAt)
	})
	if len(out) > f.Limit {
		out = out[:f.Limit]
	}
	return out, nil
}

func (s *Store) UpdateSession(ctx context.Context, tenantID, id string, title, status *string) (domain.Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (domain.Session, error) {
		sess, ok := s.sessions[id]
		if !ok || sess.TenantID != tenantID {
			return domain.Session{}, domain.ErrNotFound
		}
		if title != nil {
			sess.Title = title
		}
		if status != nil {
			switch *status {
			case "ACTIVE", "ARCHIVED":
				sess.Status = *status
			case "DELETED", "DELETE":
				removeEntry(s.buf, s.sessions, id)
				s.del("session", id)
				for key, sessionID := range s.sessionKey {
					if sessionID == id {
						removeEntry(s.buf, s.sessionKey, key)
						s.del("sessionkey", key)
					}
				}
				return domain.Session{}, nil
			default:
				return domain.Session{}, domain.ErrNotFound
			}
		}
		s.saveSession(sess)
		return sess, nil
	})
}

func (s *Store) ResumeSession(ctx context.Context, tenantID, sessionID string) (domain.SessionView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[sessionID]
	if !ok || sess.TenantID != tenantID {
		return domain.SessionView{}, domain.ErrNotFound
	}
	view := domain.SessionView{Session: sess}
	for _, br := range s.branches {
		if br.SessionID == sessionID {
			view.Branches = append(view.Branches, br)
		}
	}
	sort.Slice(view.Branches, func(i, j int) bool { return view.Branches[i].ID < view.Branches[j].ID })
	for _, t := range s.turns {
		if t.SessionID != sessionID {
			continue
		}
		if t.Status == domain.TurnRunning {
			view.ActiveTurn = &t
		}
		if t.Status == domain.TurnQueued {
			view.Queued = append(view.Queued, t)
		}
	}
	sort.Slice(view.Queued, func(i, j int) bool { return view.Queued[i].Seq < view.Queued[j].Seq })
	messages, err := s.messagesLocked(ctx, sess.DefaultBranchID, 0)
	if err != nil {
		return domain.SessionView{}, err
	}
	view.Messages = messages
	return view, nil
}

func (s *Store) SubmitTurn(ctx context.Context, req domain.SubmitTurnRequest, policy domain.BranchPolicy, maxPending int) (domain.SubmittedTurn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var result domain.SubmittedTurn
	err := s.withStateTxLocked(ctx, func() error {
		var err error
		result, err = s.submitTurnLocked(ctx, req, policy, maxPending)
		return err
	})
	if err != nil {
		return domain.SubmittedTurn{}, err
	}
	return result, nil
}

func (s *Store) submitTurnLocked(ctx context.Context, req domain.SubmitTurnRequest, policy domain.BranchPolicy, maxPending int) (domain.SubmittedTurn, error) {
	sess, ok := s.sessions[req.SessionID]
	if !ok || sess.TenantID != req.TenantID || sess.Status != "ACTIVE" {
		return domain.SubmittedTurn{}, domain.ErrNotFound
	}
	branchID := req.BranchID
	if branchID == "" {
		branchID = sess.DefaultBranchID
	}
	br, ok := s.branches[branchID]
	if !ok || br.SessionID != sess.ID {
		return domain.SubmittedTurn{}, domain.ErrNotFound
	}
	var prior domain.Turn
	err := visitObjects(ctx, s.db, `SELECT data FROM objects WHERE kind='turn' AND parent=? AND json_extract(data,'$.client_request_id')=? LIMIT 1`, func(turn domain.Turn) bool { prior = turn; return false }, branchID, req.ClientRequestID)
	if err != nil {
		return domain.SubmittedTurn{}, err
	}
	if prior.ID != "" {
		return domain.SubmittedTurn{TurnID: prior.ID, RunID: deref(prior.RunID), BranchID: branchID, Seq: prior.Seq, BranchVersion: br.Version, Status: prior.Status, Queued: prior.Status == domain.TurnQueued}, nil
	}
	if req.ExpectedVersion != nil && *req.ExpectedVersion != br.Version {
		return domain.SubmittedTurn{}, domain.ErrVersionConflict
	}
	pending := 0
	for _, t := range s.turns {
		if t.BranchID == branchID && t.Status == domain.TurnQueued {
			pending++
		}
	}
	busy := br.ActiveTurnID != nil
	if busy && policy == domain.BranchReject {
		return domain.SubmittedTurn{}, domain.ErrBranchBusy
	}
	if (busy || pending > 0) && pending >= maxPending {
		return domain.SubmittedTurn{}, domain.ErrTurnQueueFull
	}
	queued := busy || pending > 0
	turn := domain.Turn{ID: newID(), SessionID: sess.ID, BranchID: branchID, Seq: br.LastTurnSeq + 1,
		InputRef: req.InputRef, ClientRequestID: req.ClientRequestID, Status: domain.TurnQueued, CreatedAt: now()}
	s.saveTurn(turn)
	profileID, version := sess.ProfileID, sess.ProfileVersion
	if req.ProfileID != "" {
		profileID, version = req.ProfileID, req.ProfileVersion
	}
	run, _, err := s.createRunLocked(ctx, domain.CreateRunRequest{TenantID: req.TenantID, IncidentID: sess.IncidentID,
		ProfileID: profileID, ProfileVersion: version, GoalRef: req.InputRef, GoalHash: req.InputHash,
		IdempotencyKey: "turn:" + turn.ID, InitiatorType: "user", InitiatorID: req.ActorID,
		SessionID: &sess.ID, BranchID: &branchID, TurnID: &turn.ID, PendingActivation: true,
		RolloutID: req.RolloutID, InitialSteps: req.InitialSteps})
	if err != nil {
		return domain.SubmittedTurn{}, err
	}
	turn.RunID = &run.ID
	s.saveTurn(turn)
	br.LastTurnSeq = turn.Seq
	br.Version++
	s.saveBranch(br)
	status := domain.TurnQueued
	if !queued {
		if err := s.activateTurnLocked(sess, branchID, turn.ID, run.ID); err != nil {
			return domain.SubmittedTurn{}, err
		}
		status = domain.TurnRunning
	}
	br = s.branches[branchID]
	return domain.SubmittedTurn{TurnID: turn.ID, RunID: run.ID, BranchID: branchID, Seq: turn.Seq,
		BranchVersion: br.Version, Status: status, Queued: queued, Created: true}, nil
}

func (s *Store) activateTurnLocked(sess domain.Session, branchID, turnID, runID string) error {
	turn := s.turns[turnID]
	if turn.Status != domain.TurnQueued {
		return nil
	}
	br := s.branches[branchID]
	br.LastMessageSeq++
	br.ActiveTurnID = &turnID
	br.Version++
	s.saveBranch(br)
	msg := domain.Message{ID: newID(), BranchID: branchID, TurnID: turnID, Seq: br.LastMessageSeq, Role: "user",
		ContentRef: turn.InputRef, ContentHash: turn.InputRef, Kind: "text", CreatedAt: now()}
	s.saveMessage(msg)
	turn.Status = domain.TurnRunning
	turn.InputMessageCursor = &br.LastMessageSeq
	t := now()
	turn.ActivatedAt = &t
	s.saveTurn(turn)
	r := s.runs[runID]
	r.Status = domain.RunQueued
	if r.DesiredState == domain.DesiredPaused {
		r.Status = domain.RunPaused
	}
	r.Version++
	s.saveRun(r)
	s.appendEvent(r.TenantID, r.ID, "", "", "run.activated", "system", "", map[string]any{"turn_id": turnID,
		"message_cursor": br.LastMessageSeq})
	if r.Status == domain.RunPaused {
		s.appendEvent(r.TenantID, r.ID, "", "", "run.paused", "system", "", nil)
	}
	return nil
}

func (s *Store) finalizeTurnLocked(r domain.Run) {
	if r.TurnID == nil {
		return
	}
	turn, ok := s.turns[*r.TurnID]
	if !ok || (turn.Status != domain.TurnRunning && turn.Status != domain.TurnQueued) {
		return
	}
	br := s.branches[turn.BranchID]
	final := map[domain.RunStatus]domain.TurnStatus{domain.RunCompleted: domain.TurnCompleted,
		domain.RunFailed: domain.TurnFailed, domain.RunCancelled: domain.TurnCancelled}[r.Status]
	if turn.Status == domain.TurnQueued {
		turn.Status = final
		s.saveTurn(turn)
		return
	}
	ref, kind := "", "text"
	if r.Status == domain.RunCompleted && r.ResultRef != nil {
		ref = *r.ResultRef
	} else {
		kind = "status"
		ref = "status:" + string(r.Status)
	}
	br.LastMessageSeq++
	br.ActiveTurnID = nil
	br.Version++
	s.saveBranch(br)
	msg := domain.Message{ID: newID(), BranchID: turn.BranchID, TurnID: turn.ID, Seq: br.LastMessageSeq,
		Role: "assistant", ContentRef: ref, ContentHash: ref, Kind: kind, CreatedAt: now()}
	s.saveMessage(msg)
	turn.Status = final
	s.saveTurn(turn)
	s.appendEvent(r.TenantID, r.ID, "", "", "turn.finalized", "system", "", map[string]any{"turn_id": turn.ID,
		"status": final, "message_seq": br.LastMessageSeq})
	var next domain.Turn
	for _, candidate := range s.turns {
		if candidate.BranchID == turn.BranchID && candidate.Status == domain.TurnQueued && candidate.Seq > turn.Seq && (next.ID == "" || candidate.Seq < next.Seq) {
			next = candidate
		}
	}
	if next.ID != "" {
		if err := s.activateTurnLocked(s.sessions[turn.SessionID], turn.BranchID, next.ID, deref(next.RunID)); err != nil {
			s.buf.err = errors.Join(s.buf.err, err)
		}
	}
}

func (s *Store) ListTurns(ctx context.Context, tenantID, sessionID, branchID string) ([]domain.Turn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess, ok := s.sessions[sessionID]; !ok || sess.TenantID != tenantID {
		return nil, domain.ErrNotFound
	}
	var out []domain.Turn
	err := visitObjects(ctx, s.db, `SELECT data FROM objects WHERE kind='turn' AND json_extract(data,'$.session_id')=? ORDER BY seq,id`, func(t domain.Turn) bool {
		if branchID == "" || t.BranchID == branchID {
			out = append(out, t)
		}
		return true
	}, sessionID)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) GetTurn(ctx context.Context, tenantID, turnID string) (domain.Turn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok, err := readObject[domain.Turn](ctx, s.db, "turn", turnID)
	if err != nil {
		return domain.Turn{}, err
	}
	if !ok || s.sessions[t.SessionID].TenantID != tenantID {
		return domain.Turn{}, domain.ErrNotFound
	}
	return t, nil
}

func (s *Store) ForkBranch(ctx context.Context, req domain.ForkBranchRequest) (domain.Branch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeValueLocked(ctx, s, func() (domain.Branch, error) {
		sess, ok := s.sessions[req.SessionID]
		if !ok || sess.TenantID != req.TenantID {
			return domain.Branch{}, domain.ErrNotFound
		}
		parent, ok := s.branches[req.ParentBranchID]
		if !ok || parent.SessionID != req.SessionID {
			return domain.Branch{}, domain.ErrNotFound
		}
		cursor := parent.LastMessageSeq
		if req.MessageCursor != nil {
			cursor = *req.MessageCursor
		}
		br := domain.Branch{ID: newID(), SessionID: req.SessionID, ParentBranchID: &parent.ID,
			ParentMessageCursor: &cursor, Version: 1}
		s.saveBranch(br)
		messages, err := s.messagesLocked(ctx, parent.ID, cursor)
		if err != nil {
			return domain.Branch{}, err
		}
		for _, m := range messages {
			if m.Seq > cursor {
				break
			}
			cp := m
			cp.ID = newID()
			cp.BranchID = br.ID
			s.saveMessage(cp)
			br.LastMessageSeq = cp.Seq
		}
		br.LastTurnSeq = parent.LastTurnSeq
		s.saveBranch(br)
		return br, nil
	})
}

func (s *Store) BranchMessages(ctx context.Context, tenantID, branchID string, upTo int64) ([]domain.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	branch, ok := s.branches[branchID]
	if !ok || s.sessions[branch.SessionID].TenantID != tenantID {
		return nil, domain.ErrNotFound
	}
	return s.messagesLocked(ctx, branchID, upTo)
}

func (s *Store) messagesLocked(ctx context.Context, id string, upTo int64) ([]domain.Message, error) {
	query := "SELECT data FROM objects WHERE parent=? AND kind='message'"
	args := []any{id}
	if upTo > 0 {
		query += " AND seq<=?"
		args = append(args, upTo)
	}
	rows, err := s.db.QueryContext(ctx, query+" ORDER BY seq,id", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []domain.Message
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var m domain.Message
		if err := json.Unmarshal(b, &m); err != nil {
			return nil, err
		}
		if m.BranchID != id {
			return nil, errors.New("inconsistent message branch")
		}
		result = append(result, m)
	}
	return result, rows.Err()
}

var _ = errors.Is
var _ = time.Now
