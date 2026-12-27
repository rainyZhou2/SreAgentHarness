package orchestration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/incident/duty"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/work"
)

// Service is the application API of Works used by HTTP handlers and SDKs.
type Service struct {
	Store   *cpsql.Store
	Runs    Runs            // optional: cancelling a Work cancels its owner runs
	Actions *action.Runtime // optional: cancelling a Work withdraws pending external approvals
	Catalog *Catalog
	Clock   cpkit.Clock
	Log     *slog.Logger
	// AllowInlineTemplates lets callers submit a template body instead of a
	// catalog id (admin-only at the HTTP layer).
	AllowInlineTemplates bool
	Metrics              *Metrics
	// Queues are the queue limits (load shedding reads MaxBacklog).
	Queues map[work.Queue]QueueLimit
	// OnClose is called after a command closed a Work (see Orchestrator).
	OnClose func(ctx context.Context, w work.Work)
}

func (s *Service) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

// CreateCause explicitly links a new Incident to a dispatched mitigation Action.
type CreateCause struct {
	IncidentID string `json:"incident_id"`
	ActionID   string `json:"action_id"`
}

// CreateRequest creates a Work.
type CreateRequest struct {
	TenantID       string          `json:"-"`
	ActorID        string          `json:"-"`
	ActorType      string          `json:"-"`
	IdempotencyKey string          `json:"-"`
	Kind           work.Kind       `json:"kind"`
	Title          string          `json:"title,omitempty"`
	Goal           work.GoalSpec   `json:"goal"`
	TemplateID     string          `json:"template,omitempty"`
	Template       *work.Template  `json:"template_spec,omitempty"`
	Priority       int             `json:"priority,omitempty"`
	Queue          work.Queue      `json:"queue,omitempty"`
	CausedBy       *CreateCause    `json:"caused_by,omitempty"`
	Meta           json.RawMessage `json:"-"`
}

// Create creates a Work (idempotent on the key; a different body under the
// same key is ErrIdempotencyConflict).
func (s *Service) Create(ctx context.Context, req CreateRequest) (work.Work, bool, error) {
	var w work.Work
	var created bool
	err := admission.Run(ctx, admission.Work, func(ctx context.Context) error {
		n, err := s.prepareCreate(ctx, req)
		if err != nil {
			return err
		}
		w, created, err = s.Store.CreateWork(ctx, n)
		return err
	})
	if err != nil {
		return work.Work{}, false, err
	}
	return w, created, nil
}

func (s *Service) prepareCreate(ctx context.Context, req CreateRequest) (work.NewWork, error) {
	if req.Kind == "" {
		req.Kind = work.KindGeneral
	}
	var tpl work.Template
	switch {
	case req.Template != nil:
		if !s.AllowInlineTemplates {
			return work.NewWork{}, fmt.Errorf("%w: inline templates are not allowed", work.ErrInvalid)
		}
		tpl = *req.Template
	default:
		t, err := s.Catalog.ForKind(req.TemplateID, req.Kind)
		if err != nil {
			return work.NewWork{}, err
		}
		tpl = t
	}
	var subjects []work.SubjectLink
	refs, err := cpkit.NormalizeRefs(req.Goal.SubjectRefs)
	if err != nil {
		return work.NewWork{}, fmt.Errorf("%w: subject_refs: %v", work.ErrInvalid, err)
	}
	req.Goal.SubjectRefs = refs
	for _, r := range refs {
		subjects = append(subjects, work.SubjectLink{Kind: "subject", ID: r})
	}
	if req.CausedBy != nil {
		cause, err := s.validateCauseLinks(ctx, req.TenantID, req.Kind, req.Goal.SubjectRefs, *req.CausedBy)
		if err != nil {
			return work.NewWork{}, err
		}
		subjects = append(subjects, cause.Links...)
	}
	actorType := req.ActorType
	if actorType == "" {
		actorType = "user"
	}
	if err := s.shed(ctx, req, tpl); err != nil {
		return work.NewWork{}, err
	}
	return work.NewWork{TenantID: req.TenantID, Kind: req.Kind, Title: req.Title, Goal: req.Goal,
		Template: tpl, Priority: req.Priority, Queue: req.Queue, ActorType: actorType, ActorID: req.ActorID,
		IdempotencyKey: req.IdempotencyKey, Subjects: subjects, Now: s.Clock.Now()}, nil
}

// ErrOverloaded refuses a new Work while its queue sheds load (HTTP 429).
// Only batch and background queues shed; an incident is always admitted,
// and events are persisted in the inbox before any limit applies.
var ErrOverloaded = errors.New("queue is shedding load")

// shed applies the queue's backlog limit to a new Work. A replay of an
// existing idempotency key is never refused: the Work already exists.
func (s *Service) shed(ctx context.Context, req CreateRequest, tpl work.Template) error {
	q := req.Queue
	if q == "" {
		q = work.DefaultQueue(req.Kind, tpl)
	}
	lim := s.Queues[q].MaxBacklog
	if lim <= 0 || q == work.QueueCritical || q == work.QueueIncident {
		return nil
	}
	if _, err := s.Store.WorkByIdempotencyKey(ctx, req.TenantID, req.IdempotencyKey); err == nil {
		return nil
	} else if !errors.Is(err, work.ErrNotFound) {
		return err
	}
	depth, err := s.Store.QueueDepth(ctx, q, s.Clock.Now())
	if err != nil {
		return err
	}
	if depth >= lim {
		s.Metrics.shed(string(q))
		return fmt.Errorf("%w: %s has %d due Works (limit %d); retry later", ErrOverloaded, q, depth, lim)
	}
	return nil
}

// CommandRequest is an operator command.
type CommandRequest struct {
	Approver        bool            `json:"-"`
	TenantID        string          `json:"-"`
	WorkID          string          `json:"-"`
	ActorID         string          `json:"-"`
	IdempotencyKey  string          `json:"-"`
	ExpectedVersion int64           `json:"-"` // If-Match; 0 = any
	Type            string          `json:"type"`
	Reason          string          `json:"reason,omitempty"`
	Payload         json.RawMessage `json:"payload,omitempty"`
}

// CommandPayload are the per-command options.
type CommandPayload struct {
	Assignment *work.Assignment `json:"assignment,omitempty"`
	Incident   *duty.Command    `json:"incident,omitempty"`
	// replan: stage id to restart from (default: current stage).
	Stage string `json:"stage,omitempty"`
	// resolve: retry the current stage in a new generation, or skip it.
	Retry bool `json:"retry,omitempty"`
	Skip  bool `json:"skip,omitempty"`
	// confirm: satisfied | not_satisfied.
	Verdict string `json:"verdict,omitempty"`
	Comment string `json:"comment,omitempty"`
	// replan/reopen: amended goal for the new generation (RFC §6.3: the
	// goal may change, earlier generations keep theirs in work_goals).
	Goal *work.GoalSpec `json:"goal,omitempty"`
	// set_queue: the target scheduling queue.
	Queue work.Queue `json:"queue,omitempty"`
}

// Command applies an operator command. Commands are idempotent on the key:
// a replay returns the original result.
func (s *Service) Command(ctx context.Context, req CommandRequest) (work.Work, error) {
	if !work.ValidCommand(req.Type) {
		return work.Work{}, fmt.Errorf("%w: unknown command %q", work.ErrInvalid, req.Type)
	}
	if req.IdempotencyKey == "" || len(req.IdempotencyKey) > 200 {
		return work.Work{}, fmt.Errorf("%w: idempotency key is required", work.ErrInvalid)
	}
	var p CommandPayload
	if len(req.Payload) > 0 {
		if len(req.Payload) > 64<<10 {
			return work.Work{}, fmt.Errorf("%w: payload too large", work.ErrInvalid)
		}
		if err := json.Unmarshal(req.Payload, &p); err != nil {
			return work.Work{}, fmt.Errorf("%w: payload: %v", work.ErrInvalid, err)
		}
	}
	cur, err := s.Store.GetWork(ctx, req.TenantID, req.WorkID)
	if err != nil {
		return work.Work{}, err
	}
	now := s.Clock.Now()
	reason := cpkit.Truncate(strings.TrimSpace(req.Reason), 500)
	reqHash := cpkit.MustHash(struct {
		T, R string
		P    CommandPayload
		V    int64
	}{req.Type, reason, p, req.ExpectedVersion})
	assign := req.Type == work.CmdReassign || req.Type == work.CmdReopen && cur.IsImprovement()
	if assign {
		if !req.Approver {
			return work.Work{}, duty.ErrDenied
		}
		if req.ActorID == "" || req.ExpectedVersion <= 0 || p.Assignment == nil || p.Goal != nil || p.Stage != "" || !cur.IsImprovement() {
			return work.Work{}, work.ErrInvalid
		}
		reqHash = cpkit.MustHash([2]string{req.ActorID, reqHash})
	} else if p.Assignment != nil {
		return work.Work{}, work.ErrInvalid
	}
	if req.Type == work.CmdIncident {
		if req.ActorID == "" || req.ExpectedVersion <= 0 || p.Incident == nil || p.Incident.Generation < 1 {
			return work.Work{}, duty.ErrInvalid
		}
		if (p.Incident.Operation == "publish" || p.Incident.Operation == "resolve_notice") && !req.Approver {
			return work.Work{}, duty.ErrDenied
		}
		reqHash = cpkit.MustHash([2]string{req.ActorID, reqHash})
		m := work.Mutation{TenantID: req.TenantID, WorkID: req.WorkID, ExpectedVersion: req.ExpectedVersion, ActorType: "user", ActorID: req.ActorID, Now: now,
			Command: &work.CommandRecord{Key: req.IdempotencyKey, Type: req.Type, RequestHash: reqHash}}
		updated, _, err := s.Store.ApplyDuty(ctx, m, duty.Input{Command: *p.Incident, Approver: req.Approver})
		return updated, err
	}
	if p.Incident != nil {
		return work.Work{}, duty.ErrInvalid
	}
	if prev, hash, ok, err := s.Store.CommandResult(ctx, req.TenantID, req.WorkID, req.IdempotencyKey); err != nil {
		return work.Work{}, err
	} else if ok {
		if hash != reqHash {
			return work.Work{}, work.ErrIdempotencyConflict
		}
		return prev, nil
	}
	m := work.Mutation{TenantID: req.TenantID, WorkID: req.WorkID, ExpectedVersion: req.ExpectedVersion,
		ActorType: "user", ActorID: req.ActorID, Now: now,
		Command: &work.CommandRecord{Key: req.IdempotencyKey, Type: req.Type,
			RequestHash: reqHash}}
	wake := func() { m.WakeAt = &now }
	setStatus := func(st work.Status) { m.Status = &st }
	if reason != "" {
		m.Reason = &reason
	}
	if cur.IsImprovement() {
		if p.Goal != nil || p.Stage != "" || cur.NeedsAssignment(now) && !assign && req.Type != work.CmdCancel {
			return work.Work{}, fmt.Errorf("%w: use reassign with owner and due", work.ErrInvalid)
		}
		if assign {
			if (req.Type == work.CmdReopen) != cur.Status.Terminal() {
				return work.Work{}, work.ErrInvalid
			}
			amended, err := cur.Reassign(p.Assignment, now)
			if err != nil {
				return work.Work{}, err
			}
			m.Goal = &amended
			m.Reason = &reason
			m.Events = append(m.Events, work.NewEvent{Type: "improvement.reassigned", Payload: map[string]any{"previous_owner": cur.Goal.Labels["owner"], "owner": amended.Labels["owner"], "due": amended.Deadline, "overdue": cur.ImprovementOverdue(now), "reopened": req.Type == work.CmdReopen}})
		}
	}
	if cur.Template.ID == work.TemplatePostmortem && cur.Goal.Labels["source_work"] != "" && (p.Skip || p.Stage != "" || p.Goal != nil) {
		return work.Work{}, fmt.Errorf("%w: postmortem review cannot be bypassed", work.ErrInvalid)
	}
	switch req.Type {
	case work.CmdReassign:
		gen := cur.Generation + 1
		m.Generation = &gen
		m.CancelAllWatches = true
		m.ClearState = true
		// A new generation must never replay a possibly dispatched side effect.
		if stage, ok := cur.CurrentStage(); ok && stage.Type == work.StageAction && cur.Status != work.StatusNew {
			if cur.Status != work.StatusSuspended {
				setStatus(work.StatusBlocked)
			}
			m.ClearWake = true
			reason = work.ImprovementReviewReason
			break
		}
		if cur.Status != work.StatusSuspended && (cur.Status != work.StatusBlocked || cur.Reason == work.ImprovementOverdueReason || cur.Reason == work.ImprovementUnassignedReason) {
			if cur.Status != work.StatusNew {
				setStatus(work.StatusActive)
			}
			wake()
		}
	case work.CmdPause:
		setStatus(work.StatusSuspended)
		m.ClearWake = true
	case work.CmdResume:
		if cur.Status != work.StatusSuspended {
			return work.Work{}, &work.TransitionError{From: cur.Status, To: work.StatusActive}
		}
		setStatus(work.StatusActive)
		wake()
	case work.CmdCancel:
		setStatus(work.StatusCancelled)
		m.CancelAllWatches = true
	case work.CmdWake:
		wake()
	case work.CmdSetQueue:
		if !work.ValidQueue(p.Queue) {
			return work.Work{}, fmt.Errorf("%w: set_queue needs a known queue", work.ErrInvalid)
		}
		if cur.Status.Terminal() {
			return work.Work{}, &work.TransitionError{From: cur.Status, To: cur.Status}
		}
		q := p.Queue
		m.Queue = &q
		wake()
	case work.CmdReplan, work.CmdReopen:
		idx := cur.Stage
		if req.Type == work.CmdReopen {
			idx = 0
		} else if p.Stage == "" && cur.Status == work.StatusBlocked && proposalSource(&cur, idx) {
			records, err := s.Store.ListActions(ctx, cur.TenantID, cur.ID)
			if err != nil {
				return work.Work{}, err
			}
			for _, r := range records {
				if r.Generation != cur.Generation || r.StageID != cur.Template.Stages[cur.Stage].ID {
					continue
				}
				if !rejectedBeforeDispatch(&cur, r) {
					return work.Work{}, fmt.Errorf("%w: action requires review before replanning", work.ErrInvalid)
				}
				idx = cur.Stage - 1
			}
		}
		if p.Stage != "" {
			i, ok := cur.Template.Index(p.Stage)
			if !ok {
				return work.Work{}, fmt.Errorf("%w: unknown stage %q", work.ErrInvalid, p.Stage)
			}
			idx = i
		}
		if idx >= len(cur.Template.Stages) {
			idx = len(cur.Template.Stages) - 1
		}
		if req.Type == work.CmdReplan && cur.Replans >= cur.Template.Limits.MaxReplans {
			return work.Work{}, fmt.Errorf("%w: replan budget (%d) is exhausted", work.ErrInvalid, cur.Template.Limits.MaxReplans)
		}
		gen := cur.Generation + 1
		m.Stage, m.Generation, m.ClearState, m.CancelAllWatches = &idx, &gen, true, true
		if p.Goal != nil {
			// Changing the goal cannot move a child or a review into another incident or generation.
			for _, key := range []string{"parent_work", "child_key", "parent_generation", "source_work", "source_generation", "improvement"} {
				if value, exists := cur.Goal.Labels[key]; exists {
					if p.Goal.Labels == nil {
						p.Goal.Labels = make(map[string]string)
					}
					p.Goal.Labels[key] = value
				} else {
					delete(p.Goal.Labels, key)
				}
			}
			if err := p.Goal.Normalize(); err != nil {
				return work.Work{}, err
			}
			m.Goal = p.Goal
		}
		if req.Type == work.CmdReplan {
			m.AddReplans = 1
		}
		setStatus(work.StatusActive)
		wake()
	case work.CmdResolve:
		if cur.Status != work.StatusBlocked {
			return work.Work{}, &work.TransitionError{From: cur.Status, To: work.StatusActive}
		}
		stage, ok := cur.CurrentStage()
		switch {
		case cur.Template.RequireFailback && p.Skip:
			return work.Work{}, fmt.Errorf("%w: cannot skip a failback stage", work.ErrInvalid)
		case p.Retry && cur.Template.RequireFailback && ok && cur.Stage == len(cur.Template.Stages)-1 && stage.Type == work.StageVerify:
			a, err := s.Store.LatestWorkAction(ctx, cur.TenantID, cur.ID)
			if err != nil {
				return work.Work{}, err
			}
			if !verifiedCorrection(cur, a) {
				return work.Work{}, fmt.Errorf("%w: verified correction required", work.ErrInvalid)
			}
			m.StageState = mustJSON(stageState{StageID: stage.ID, Generation: cur.Generation, StartedAt: now, VerificationID: cpkit.NewID()})
		case p.Skip:
			next := cur.Stage + 1
			m.Stage, m.ClearState = &next, true
		case p.Retry:
			gen := cur.Generation + 1
			m.Generation, m.ClearState = &gen, true
		}
		setStatus(work.StatusActive)
		wake()
	case work.CmdConfirm:
		var v outcome.Verdict
		switch strings.ToLower(p.Verdict) {
		case "satisfied", "yes", "true":
			v = outcome.Satisfied
		case "not_satisfied", "no", "false":
			v = outcome.NotSatisfied
		default:
			return work.Work{}, fmt.Errorf("%w: confirm needs verdict satisfied|not_satisfied", work.ErrInvalid)
		}
		if cur.Status.Terminal() {
			return work.Work{}, &work.TransitionError{From: cur.Status, To: cur.Status}
		}
		stageID := "final"
		if st, ok := cur.CurrentStage(); ok {
			stageID = st.ID
		}
		m.Outcome = &outcome.Evaluation{ID: cpkit.NewID(), SpecHash: "human", Verdict: v, RawVerdict: v,
			EvaluatedAt: now, Stage: stageID, Generation: cur.Generation,
			Objectives: []outcome.ObjectiveResult{{ID: "human_confirmation", Kind: outcome.KindHuman, Verdict: v,
				Reason: cpkit.Truncate(p.Comment, 500)}},
			Reasons: []string{"confirmed by " + req.ActorID}}
		m.Events = append(m.Events, work.NewEvent{Type: "work.confirmed", Payload: map[string]any{"verdict": v,
			"stage_id": stageID, "comment": cpkit.Truncate(p.Comment, 500)}})
		wake()
	}
	w, applied, err := s.Store.ApplyCommand(ctx, m)
	if err != nil || !applied {
		return w, err
	}
	s.Metrics.improvement(m.Events)
	if w.Status != cur.Status {
		s.Metrics.transition(string(w.Kind), string(w.Status))
		s.Metrics.closed(w, now)
		if w.Status.Terminal() && s.OnClose != nil {
			s.OnClose(ctx, w)
		}
	}
	switch {
	case req.Type == work.CmdReplan:
		s.Metrics.replan("operator")
	case req.Type == work.CmdReopen:
		s.Metrics.replan("reopen")
	case req.Type == work.CmdResolve && p.Retry:
		s.Metrics.replan("retry")
	}
	if req.Type == work.CmdCancel {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := recoverWorkRevocations(cleanupCtx, s.Store, s.Runs, s.Actions, w.TenantID, w.ID, w.Generation, work.MaxGraphNodes); err != nil {
			s.log().Warn("clean up cancelled Work", "work_id", w.ID, "generation", w.Generation, "err", err)
		}
	}
	return w, nil
}
