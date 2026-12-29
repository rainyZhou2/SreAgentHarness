// Package api exposes the REST + SSE control plane (§17).
//
// Every request is authenticated (static token, OIDC JWT, or — development
// only — X-Tenant-ID/X-Actor-ID headers) and authorized by route role (see
// authz.go). The principal's tenant scopes all queries (RLS, §13.7).
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/admission"
	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventbus"
	"go-sre-harness/internal/graph"
	"go-sre-harness/internal/obs"
	"go-sre-harness/internal/policy"
	"go-sre-harness/internal/profile"
	"go-sre-harness/internal/security"
	contracts "go-sre-harness/internal/store"
	"go-sre-harness/internal/stream"
	"go-sre-harness/internal/tools"
)

type Store interface {
	CreateRun(ctx context.Context, req domain.CreateRunRequest) (domain.Run, bool, error)
	GetRun(ctx context.Context, tenantID, runID string) (domain.Run, error)
	ListRuns(ctx context.Context, tenantID string, status domain.RunStatus, limit int) ([]domain.Run, error)
	ListSteps(ctx context.Context, tenantID, runID string) ([]domain.Step, error)
	LoadFlow(ctx context.Context, tenantID, runID string) (domain.FlowSnapshot, error)
	ListProfiles(ctx context.Context, tenantID string) ([]domain.ProfileInfo, error)
	// RunTrace returns the thoughts and capability refs keyed by step id.
	RunTrace(ctx context.Context, tenantID, runID string) (map[string][]domain.Thought, map[string][]domain.CapabilityRef, error)
	ListEvents(ctx context.Context, tenantID, runID string, afterSeq int64, limit int) ([]domain.Event, error)
	ListApprovals(ctx context.Context, tenantID, runID string) ([]domain.ApprovalRequest, error)
	ApplyCommand(ctx context.Context, tenantID, runID string, req domain.CommandRequest) (domain.Command, error)
	GetCommand(ctx context.Context, tenantID, runID, commandID string) (domain.Command, error)

	// Conversation (§29).
	CreateSession(ctx context.Context, req domain.CreateSessionRequest) (domain.Session, bool, error)
	GetSession(ctx context.Context, tenantID, sessionID string) (domain.Session, error)
	ListSessions(ctx context.Context, tenantID string, f contracts.SessionFilter) ([]contracts.SessionSummary, error)
	UpdateSession(ctx context.Context, tenantID, id string, title, status *string) (domain.Session, error)
	ListPendingApprovals(ctx context.Context, tenantID string, limit int) ([]contracts.PendingApproval, error)
	ResumeSession(ctx context.Context, tenantID, sessionID string) (domain.SessionView, error)
	SubmitTurn(ctx context.Context, req domain.SubmitTurnRequest, policy domain.BranchPolicy, maxPending int) (domain.SubmittedTurn, error)
	ListTurns(ctx context.Context, tenantID, sessionID, branchID string) ([]domain.Turn, error)
	GetTurn(ctx context.Context, tenantID, turnID string) (domain.Turn, error)
	ForkBranch(ctx context.Context, req domain.ForkBranchRequest) (domain.Branch, error)
	BranchMessages(ctx context.Context, tenantID, branchID string, upTo int64) ([]domain.Message, error)

	// Model usage and cost (§34, §36).
	ListModelRequests(ctx context.Context, tenantID, runID string) ([]contracts.ModelRequestView, error)
	RunCost(ctx context.Context, tenantID, runID string) (contracts.CostSummary, error)
	TenantCost(ctx context.Context, tenantID string, since time.Time) (contracts.CostSummary, error)
	ListStreamSegments(ctx context.Context, tenantID, runID string) ([]contracts.SegmentView, error)

	// Checkpoints and fork (§29.4).
	ListCheckpoints(ctx context.Context, tenantID, runID string) ([]contracts.Checkpoint, error)
	ForkRun(ctx context.Context, req contracts.ForkRunRequest) (domain.Run, bool, error)
	StepOutputRevisions(ctx context.Context, tenantID, stepID string) ([]contracts.OutputRevision, error)
}

type Server struct {
	Store          Store
	Artifacts      artifact.Store
	DefaultProfile string
	DefaultVersion int64
	// ReleaseVersion and BuildRevision identify this whole-service release.
	ReleaseVersion string
	BuildRevision  string
	// AutoProfileID/Version are used for auto sessions (plan-first runs). The
	// plan step may choose any tool this profile allows.
	AutoProfileID      string
	AutoProfileVersion int64
	PollInterval       time.Duration // SSE DB polling; events are always read from the DB cursor
	Log                *slog.Logger

	// Conversation policy (§29.2).
	BranchPolicy   domain.BranchPolicy
	MaxPendingTurn int
	// Deltas is the ephemeral token stream (optional).
	Deltas stream.Bus
	// Events distributes committed run events to replicas (optional). Without
	// it, or in poll mode, SSE reads the durable log directly.
	Events     eventbus.Bus
	StreamMode string
	// StreamTick is the durable-log check while live delivery is healthy.
	StreamTick time.Duration
	// Rules returns the enforced rules of a profile version; commands that
	// plan tool steps (replace_pending_input) decide through them. Nil means
	// unrestricted.
	Rules func(ctx context.Context, tenantID, profileID string, version int64) (profile.Rules, error)
	// ResolveProfile picks the profile version for a new run (channel/canary, §32).
	ResolveProfile func(ctx context.Context, tenantID, profileID, routingKey string) (int64, *string)

	// Tools and Policy let the API compute intents server-side for
	// replace_pending_input (the client never supplies an intent).
	Tools  *tools.Registry
	Policy policy.Gate

	// Graph serves the capability/memory provenance views.
	Graph *graph.Service

	// Auth authenticates requests; nil means development header mode.
	Auth *auth.Chain
	// Admission bounds team-mode role reads and idempotent intake writes.
	Admission *admission.Policy
	// Audit records security-relevant decisions (optional).
	Audit Auditor
	// Metrics, when set, is exposed on GET /metrics.
	Metrics *obs.Metrics
	// Admin enables /api/admin routes (role bindings, audit log).
	Admin AdminStore
	// AuthConfig is public login metadata (issuer/client id); nil means token auth.
	AuthConfig *AuthConfig
	// ReadyCheck verifies backing dependencies for GET /readyz (optional).
	ReadyCheck func(ctx context.Context) error

	// Plugins, when set, backs GET /api/admin/plugins.
	Plugins func() any

	extensions []Extension
	extRoles   map[string]auth.Role
	hub        *eventHub
}

// Extension is an API route plugin. Every non-GET route it registers must be
// declared in RouteRoles, otherwise the authorization middleware denies it.
// GET routes default to viewer unless declared.
type Extension interface {
	Register(mux *http.ServeMux)
	RouteRoles() map[string]auth.Role
}

// AdminStore backs the /api/admin routes.
type AdminStore interface {
	BindRole(ctx context.Context, tenantID, principalID string, role auth.Role, actor string) error
	UnbindRole(ctx context.Context, tenantID, principalID string, role auth.Role) error
	ListAudit(ctx context.Context, tenantID string, limit int) ([]contracts.AuditEntry, error)
	ListRoleBindings(ctx context.Context, tenantID string) ([]contracts.RoleBinding, error)
	ListRevocations(ctx context.Context, tenantID string, limit int) ([]contracts.RevocationEvent, error)
}

// Extend adds an API extension (memory, evaluation, plugins, ...).
func (s *Server) Extend(ext Extension) { s.extensions = append(s.extensions, ext) }

func (s *Server) Handler() http.Handler {
	if s.PollInterval == 0 {
		s.PollInterval = 500 * time.Millisecond
	}
	if s.StreamTick <= 0 {
		s.StreamTick = 30 * time.Second
	}
	if s.pushEnabled() {
		s.hub = newEventHub(s.Events, s.Log)
	}
	mux := http.NewServeMux()
	RegisterProbes(mux, s.ReadyCheck, s.Log)
	mux.HandleFunc("GET /api/service", s.service)
	mux.HandleFunc("GET /api/auth/config", s.authConfig)
	mux.HandleFunc("POST /api/runs", s.createRun)
	mux.HandleFunc("GET /api/runs", s.listRuns)
	mux.HandleFunc("GET /api/runs/{run_id}", s.getRun)
	mux.HandleFunc("GET /api/runs/{run_id}/steps", s.listSteps)
	mux.HandleFunc("GET /api/runs/{run_id}/inspection", s.inspectRun)
	mux.HandleFunc("GET /api/runs/{run_id}/projection", s.getRunProjection)
	mux.HandleFunc("GET /api/runs/{run_id}/flow", s.getFlow)
	mux.HandleFunc("GET /api/runs/{run_id}/attachments/{index}", s.getAttachment)
	mux.HandleFunc("GET /api/profiles", s.listProfiles)
	mux.HandleFunc("GET /api/runs/{run_id}/approvals", s.listApprovals)
	mux.HandleFunc("GET /api/runs/{run_id}/events", s.listEvents)
	mux.HandleFunc("GET /api/runs/{run_id}/events/stream", s.streamEvents)
	mux.HandleFunc("POST /api/runs/{run_id}/commands", s.postCommand)
	mux.HandleFunc("GET /api/runs/{run_id}/commands/{command_id}", s.getCommand)
	mux.HandleFunc("GET /api/runs/{run_id}/model-requests", s.listModelRequests)
	mux.HandleFunc("GET /api/runs/{run_id}/checkpoints", s.listCheckpoints)
	mux.HandleFunc("POST /api/runs/{run_id}/fork", s.forkRun)
	mux.HandleFunc("GET /api/runs/{run_id}/steps/{step_id}/revisions", s.stepRevisions)
	mux.HandleFunc("GET /api/runs/{run_id}/cost", s.runCost)
	mux.HandleFunc("GET /api/runs/{run_id}/stream-segments", s.listSegments)
	mux.HandleFunc("GET /api/graph/search", s.graphSearch)
	mux.HandleFunc("GET /api/graph/neighborhood", s.graphNeighborhood)
	mux.HandleFunc("POST /api/graph/relations", s.graphRelate)
	mux.HandleFunc("DELETE /api/graph/relations", s.graphUnrelate)
	mux.HandleFunc("GET /api/capabilities", s.capabilities)
	mux.HandleFunc("GET /api/usage", s.tenantUsage)
	mux.HandleFunc("POST /api/sessions", s.createSession)
	mux.HandleFunc("GET /api/sessions", s.listSessions)
	mux.HandleFunc("GET /api/sessions/{session_id}", s.getSession)
	mux.HandleFunc("PATCH /api/sessions/{session_id}", s.updateSession)
	mux.HandleFunc("GET /api/approvals", s.listPendingApprovals)
	mux.HandleFunc("POST /api/sessions/{session_id}/turns", s.submitTurn)
	mux.HandleFunc("GET /api/sessions/{session_id}/turns", s.listTurns)
	mux.HandleFunc("GET /api/sessions/{session_id}/turns/{turn_id}", s.getTurn)
	mux.HandleFunc("POST /api/sessions/{session_id}/branches", s.forkBranch)
	mux.HandleFunc("GET /api/sessions/{session_id}/branches/{branch_id}/messages", s.branchMessages)
	if s.Metrics != nil {
		mux.Handle("GET /metrics", s.Metrics.Reg.Handler())
	}
	if s.Admin != nil {
		mux.HandleFunc("POST /api/admin/role-bindings", s.bindRole)
		mux.HandleFunc("DELETE /api/admin/role-bindings", s.unbindRole)
		mux.HandleFunc("GET /api/admin/audit", s.listAudit)
		mux.HandleFunc("GET /api/admin/role-bindings", s.listRoleBindings)
		mux.HandleFunc("GET /api/admin/security/revocations", s.listRevocations)
	}
	mux.HandleFunc("GET /api/whoami", s.whoami)
	if s.Plugins != nil {
		mux.HandleFunc("GET /api/admin/plugins", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, http.StatusOK, s.Plugins()) })
	}
	s.extRoles = map[string]auth.Role{}
	for _, ext := range s.extensions {
		for pattern, role := range ext.RouteRoles() {
			if _, core := routeRoles[pattern]; core || publicRoutes[pattern] {
				continue // extensions cannot relax core routes
			}
			s.extRoles[pattern] = role
		}
		ext.Register(mux)
	}
	return s.authMiddleware(mux)
}

type identity struct{ tenant, actor string }

// ident returns the authenticated principal set by the auth middleware.
func ident(w http.ResponseWriter, r *http.Request) (identity, bool) {
	p, ok := auth.FromContext(r.Context())
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthenticated", "authentication required")
		return identity{}, false
	}
	return identity{tenant: p.Tenant, actor: p.Subject}, true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, kind, msg string) {
	writeJSON(w, code, map[string]string{"error": kind, "message": msg})
}

func (s *Server) storeErr(w http.ResponseWriter, err error) {
	var sec *security.Error
	switch {
	case errors.As(err, &sec):
		if sec.Code == security.PolicyUnavailable {
			writeErr(w, http.StatusServiceUnavailable, string(sec.Code), "authorization unavailable")
		} else {
			writeErr(w, http.StatusForbidden, string(sec.Code), "operation not authorized")
		}
	case errors.Is(err, contracts.ErrPageCursor):
		writeErr(w, http.StatusBadRequest, "invalid_cursor", "invalid or unsupported page cursor")
	case errors.Is(err, domain.ErrNotFound):
		writeErr(w, http.StatusNotFound, "not_found", "run or resource not found")
	default:
		s.Log.Error("api", "err", err)
		writeErr(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

type createRunBody struct {
	Goal           string  `json:"goal"`
	ProfileID      string  `json:"profile_id"`
	ProfileVersion int64   `json:"profile_version"`
	IncidentID     *string `json:"incident_id"`
	// Context is optional run context pinned in the goal artifact; the
	// server sets received_at.
	Context *runContextBody `json:"context,omitempty"`
}

type runContextBody struct {
	Window      *domain.TimeWindow `json:"window,omitempty"`
	Services    []string           `json:"services,omitempty"`
	Incident    string             `json:"incident,omitempty"`
	Labels      map[string]string  `json:"labels,omitempty"`
	Attachments []string           `json:"attachments,omitempty"`
	Mode        string             `json:"mode,omitempty"`
}

// goalContext validates client-supplied run context.
func (b *runContextBody) goalContext(source string) (domain.GoalContext, string) {
	gc := domain.GoalContext{Source: source}
	if b == nil {
		return gc, ""
	}
	switch b.Mode {
	case "", "react", "flow":
	default:
		return gc, "context.mode must be react or flow"
	}
	if len(b.Services) > 20 || len(b.Labels) > 50 || len(b.Attachments) > 8 {
		return gc, "context has too many services, labels or notes"
	}
	var notesSize int
	for _, note := range b.Attachments {
		notesSize += len(note)
		if len(note) > 64<<10 {
			return gc, "context note is too large"
		}
	}
	if notesSize > 256<<10 {
		return gc, "context notes are too large"
	}
	if w := b.Window; w != nil {
		if w.Start.IsZero() || (!w.End.IsZero() && !w.End.After(w.Start)) {
			return gc, "context.window needs start, and end after start"
		}
	}
	gc.Window, gc.Services, gc.Incident, gc.Labels, gc.Attachments, gc.Mode = b.Window, b.Services, b.Incident, b.Labels, b.Attachments, b.Mode
	return gc, ""
}

func (s *Server) createRun(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 200 {
		writeErr(w, http.StatusBadRequest, "idempotency_key_required", "Idempotency-Key header is required")
		return
	}
	var body createRunBody
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil || strings.TrimSpace(body.Goal) == "" {
		writeErr(w, http.StatusBadRequest, "invalid_body", "goal is required")
		return
	}
	gc, msg := body.Context.goalContext("api")
	if msg != "" {
		writeErr(w, http.StatusBadRequest, "invalid_context", msg)
		return
	}
	run, created, err := s.StartRun(r.Context(), StartRunRequest{TenantID: id.tenant, ActorID: id.actor, InitiatorType: "user",
		Goal: body.Goal, Context: gc, ProfileID: body.ProfileID, ProfileVersion: body.ProfileVersion,
		IncidentID: body.IncidentID, IdempotencyKey: userScopedKey(id.actor, key)})
	if err != nil {
		if errors.Is(err, ErrArtifactUnavailable) {
			writeErr(w, http.StatusServiceUnavailable, "artifact_store_unavailable", "retry later")
			return
		}
		if strings.Contains(err.Error(), "foreign key") {
			writeErr(w, http.StatusUnprocessableEntity, "unknown_profile_or_incident", err.Error())
			return
		}
		s.domainErr(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"run_id": run.ID, "status": run.DisplayStatus(), "created": created,
		"version": run.Version, "stream_url": fmt.Sprintf("/api/runs/%s/events/stream", run.ID)})
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	run, err := s.Store.GetRun(r.Context(), id.tenant, r.PathValue("run_id"))
	if err != nil {
		s.storeErr(w, err)
		return
	}
	out := map[string]any{"run": run, "display_status": run.DisplayStatus(), "goal": s.goalText(r.Context(), id.tenant, run)}
	if run.ResultRef != nil {
		if data, err := s.Artifacts.Get(r.Context(), id.tenant, *run.ResultRef); err == nil {
			out["result"] = json.RawMessage(data)
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// listRuns returns the tenant's most recent runs, newest first.
func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	limit, ok := pageLimit(w, r, 50, 200)
	if !ok {
		return
	}
	status := domain.RunStatus(r.URL.Query().Get("status"))
	p, _ := auth.FromContext(r.Context())
	var runs []domain.Run
	var err error
	var next string
	cursor := r.URL.Query().Get("cursor")
	if pager, ok := s.Store.(interface {
		ListRunsPage(context.Context, string, domain.RunStatus, int, *string, string) ([]domain.Run, string, error)
	}); ok {
		var owner *string
		if !isAdmin(p) {
			owner = &id.actor
		}
		runs, next, err = pager.ListRunsPage(r.Context(), id.tenant, status, limit, owner, cursor)
	} else if cursor != "" {
		err = contracts.ErrPageCursor
	} else if lister, ok := s.Store.(interface {
		ListRunsFor(ctx context.Context, tenantID string, status domain.RunStatus, limit int, userID string) ([]domain.Run, error)
	}); ok && !isAdmin(p) {
		runs, err = lister.ListRunsFor(r.Context(), id.tenant, status, limit, id.actor)
	} else {
		runs, err = s.Store.ListRuns(r.Context(), id.tenant, status, limit)
		if err == nil && !isAdmin(p) { // a store without the filter: narrow afterwards
			kept := runs[:0]
			for _, run := range runs {
				if ownsRun(p, run) {
					kept = append(kept, run)
				}
			}
			runs = kept
		}
	}
	if err != nil {
		s.storeErr(w, err)
		return
	}
	type item struct {
		domain.Run
		DisplayStatus string `json:"display_status"`
		Goal          string `json:"goal"`
	}
	out := make([]item, 0, len(runs))
	for _, run := range runs {
		out = append(out, item{Run: run, DisplayStatus: run.DisplayStatus(), Goal: s.goalText(r.Context(), id.tenant, run)})
	}
	writePage(w, "runs", out, next)
}

// maxInlineArtifact bounds artifacts inlined into step listings.
const maxInlineArtifact = 256 << 10

// artifactJSON returns a JSON artifact for inlining, or nil when it is
// missing, too large or not JSON.
func (s *Server) artifactJSON(ctx context.Context, tenant, ref string) json.RawMessage {
	if ref == "" || s.Artifacts == nil {
		return nil
	}
	data, err := s.Artifacts.Get(ctx, tenant, ref)
	if err != nil || len(data) > maxInlineArtifact || !json.Valid(data) {
		return nil
	}
	return data
}

// goalText reads the goal artifact ("" when unavailable).
func (s *Server) goalText(ctx context.Context, tenant string, run domain.Run) string {
	if run.GoalRef == "" || s.Artifacts == nil {
		return ""
	}
	data, err := s.Artifacts.Get(ctx, tenant, run.GoalRef)
	if err != nil {
		return ""
	}
	var g struct {
		Goal string `json:"goal"`
	}
	if json.Unmarshal(data, &g) != nil {
		return ""
	}
	return g.Goal
}

func (s *Server) listSteps(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	if _, err := s.Store.GetRun(r.Context(), id.tenant, r.PathValue("run_id")); err != nil {
		s.storeErr(w, err)
		return
	}
	steps, err := s.Store.ListSteps(r.Context(), id.tenant, r.PathValue("run_id"))
	if err != nil {
		s.storeErr(w, err)
		return
	}
	if r.URL.Query().Get("expand") != "io" {
		writeJSON(w, http.StatusOK, map[string]any{"steps": steps})
		return
	}
	// expand=io resolves each step's input and output artifacts so clients
	// can show tool arguments, observations and decisions inline.
	type stepIO struct {
		domain.Step
		Input        json.RawMessage        `json:"input,omitempty"`
		Output       json.RawMessage        `json:"output,omitempty"`
		Thoughts     []domain.Thought       `json:"thoughts,omitempty"`
		Capabilities []domain.CapabilityRef `json:"capabilities,omitempty"`
	}
	thoughts, caps, traceErr := s.Store.RunTrace(r.Context(), id.tenant, r.PathValue("run_id"))
	if traceErr != nil {
		s.Log.Warn("run trace", "run", r.PathValue("run_id"), "err", traceErr)
	}
	out := make([]stepIO, 0, len(steps))
	for _, st := range steps {
		x := stepIO{Step: st, Input: s.artifactJSON(r.Context(), id.tenant, st.InputRef),
			Thoughts: thoughts[st.ID], Capabilities: caps[st.ID]}
		if st.OutputRef != nil {
			x.Output = s.artifactJSON(r.Context(), id.tenant, *st.OutputRef)
		}
		out = append(out, x)
	}
	writeJSON(w, http.StatusOK, map[string]any{"steps": out})
}

func (s *Server) listApprovals(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	list, err := s.Store.ListApprovals(r.Context(), id.tenant, r.PathValue("run_id"))
	if err != nil {
		s.storeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"approvals": list})
}

func afterSeq(r *http.Request) int64 {
	v := r.URL.Query().Get("after_seq")
	if v == "" {
		v = r.Header.Get("Last-Event-ID")
	}
	n, _ := strconv.ParseInt(v, 10, 64)
	return max(n, 0)
}

func (s *Server) listEvents(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	if _, err := s.Store.GetRun(r.Context(), id.tenant, r.PathValue("run_id")); err != nil {
		s.storeErr(w, err)
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	events, err := s.Store.ListEvents(r.Context(), id.tenant, r.PathValue("run_id"), afterSeq(r), limit)
	if err != nil {
		s.storeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) postCommand(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 200 {
		writeErr(w, http.StatusBadRequest, "idempotency_key_required", "Idempotency-Key header is required")
		return
	}
	var req domain.CommandRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10)).Decode(&req); err != nil || req.Type == "" {
		writeErr(w, http.StatusBadRequest, "invalid_body", "type is required")
		return
	}
	req.IdempotencyKey, req.ActorID = key, id.actor
	if !s.requireCommandRole(w, r, id, req.Type) {
		return
	}
	if code, msg := s.prepareCommand(r, id, &req); code != 0 {
		writeErr(w, code, "invalid_command", msg)
		return
	}
	cmd, err := s.Store.ApplyCommand(r.Context(), id.tenant, r.PathValue("run_id"), req)
	if _, sensitive := commandRoles[req.Type]; sensitive || req.Type == domain.CmdCancel {
		outcome, details := "applied", map[string]any{"command_id": cmd.ID, "payload_bytes": len(req.Payload)}
		var rj *domain.RejectedError
		if errors.As(err, &rj) {
			outcome, details["reason"] = "rejected", rj.Reason
		} else if err != nil {
			outcome, details["error"] = "rejected", err.Error()
		}
		s.audit(r.Context(), contracts.AuditEntry{TenantID: id.tenant, ActorType: "user", ActorID: id.actor,
			Action: "command." + string(req.Type), ResourceType: "run", ResourceID: r.PathValue("run_id"),
			Outcome: outcome, Details: details, TraceID: obs.TraceID(r.Context())})
	}
	var rej *domain.RejectedError
	switch {
	case err == nil:
		// 202: the command is durable and applied to desired state; the run's
		// actual transition is reported by events (run.paused, ...).
		writeJSON(w, http.StatusAccepted, cmd)
	case errors.Is(err, domain.ErrVersionConflict):
		writeJSON(w, http.StatusConflict, map[string]any{"error": "version_conflict", "command": cmd})
	case errors.As(err, &rej):
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": rej.Reason, "command": cmd})
	default:
		s.storeErr(w, err)
	}
}

func (s *Server) getCommand(w http.ResponseWriter, r *http.Request) {
	id, ok := ident(w, r)
	if !ok {
		return
	}
	cmd, err := s.Store.GetCommand(r.Context(), id.tenant, r.PathValue("run_id"), r.PathValue("command_id"))
	if err != nil {
		s.storeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, cmd)
}

// RegisterProbes serves the same health contract on the API and metrics listeners.
func RegisterProbes(mux *http.ServeMux, check func(context.Context) error, log *slog.Logger) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if check != nil {
			// Leave time for a response before the kubelet's three-second deadline.
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := check(ctx); err != nil {
				if log != nil {
					log.Warn("readiness check failed", "timeout", errors.Is(err, context.DeadlineExceeded))
				}
				writeErr(w, http.StatusServiceUnavailable, "not_ready", "service is not ready")
				return
			}
		}
		w.Write([]byte("ok"))
	})
}
