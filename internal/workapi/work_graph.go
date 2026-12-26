package workapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"go-sre-harness/internal/incident"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/projection/workview"
	"go-sre-harness/internal/protocol"
	"go-sre-harness/internal/work"
)

// ---- work graph ----

func (a *API) workGraph(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	g, err := a.Store.WorkGraph(r.Context(), p.Tenant, r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !a.checkSubjects(w, r, p, "work.graph", g.RootID, g.SubjectRefs) {
		return
	}
	writeJSON(w, http.StatusOK, g)
}

func (a *API) createChild(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var req orchestration.ChildRequest
	if !decode(w, r, &req) {
		return
	}
	if req.Goal.Labels["source_work"] != "" || req.Goal.Labels["improvement"] != "" || req.Goal.Labels["source_generation"] != "" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "a child cannot own a postmortem link")
		return
	}
	for _, ref := range req.Goal.SubjectRefs {
		if !p.AllowsResource(ref) {
			a.outOfScope(w, r, p, "work.create_child", "subject", ref, "subject "+ref+" is outside the caller's scope")
			return
		}
	}
	req.Scope = p.AllowsResource
	req.TenantID, req.ParentID, req.ActorID, req.ActorType, req.IdempotencyKey = p.Tenant, r.PathValue("id"), p.Subject, "user", key
	wk, created, err := a.Service.CreateChild(r.Context(), req)
	if errors.Is(err, work.ErrResourceScope) {
		a.outOfScope(w, r, p, "work.create_child", "work", req.ParentID, "parent or dependency outside caller scope")
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	code := http.StatusOK
	if created {
		code = http.StatusCreated
	}
	etag(w, wk.Version)
	w.Header().Set("Location", "/api/works/"+wk.ID)
	writeJSON(w, code, wk)
}

func (a *API) addDependency(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	version, ok := ifMatch(w, r)
	if !ok {
		return
	}
	var req struct {
		UpstreamID   string              `json:"upstream_work_id"`
		Kind         work.DependencyKind `json:"kind,omitempty"`
		PredicateRef string              `json:"predicate_ref,omitempty"`
		Optional     bool                `json:"optional,omitempty"`
	}
	if !decode(w, r, &req) {
		return
	}
	dep := work.Dependency{ParentWorkID: req.UpstreamID, ChildWorkID: r.PathValue("id"), Kind: req.Kind,
		PredicateRef: req.PredicateRef, Required: !req.Optional}
	if p.Scope != nil && len(p.Scope.Resources) > 0 {
		g, err := a.Store.WorkGraph(r.Context(), p.Tenant, dep.ChildWorkID)
		if err != nil {
			a.fail(w, r, err)
			return
		}
		if !a.checkSubjects(w, r, p, "work.add_dependency", g.RootID, g.SubjectRefs) {
			return
		}
	}
	err := a.Service.AddDependency(r.Context(), p.Tenant, dep, version, p.AllowsResource)
	if errors.Is(err, work.ErrResourceScope) {
		a.outOfScope(w, r, p, "work.add_dependency", "work", dep.ChildWorkID, "dependency outside caller scope")
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	g, err := a.Store.WorkGraph(r.Context(), p.Tenant, dep.ChildWorkID)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !a.checkSubjects(w, r, p, "work.graph", g.RootID, g.SubjectRefs) {
		return
	}
	writeJSON(w, http.StatusOK, g)
}

func (a *API) linkIncidentCause(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	if strings.TrimSpace(r.Header.Get("If-Match")) == "" {
		writeErr(w, http.StatusPreconditionRequired, "if_match_required", "If-Match must contain the current Work version")
		return
	}
	version, ok := ifMatch(w, r)
	if !ok {
		return
	}
	var req orchestration.LinkCauseRequest
	if !decode(w, r, &req) {
		return
	}
	target, err := a.Store.GetWork(r.Context(), p.Tenant, r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	for _, ref := range target.Goal.SubjectRefs {
		if !p.AllowsResource(ref) {
			a.outOfScope(w, r, p, "work.incident_cause.link", "work", target.ID, "the Work is outside the caller's scope")
			return
		}
	}
	req.TenantID, req.WorkID, req.ActorID = p.Tenant, target.ID, p.Subject
	req.IdempotencyKey, req.ExpectedVersion = key, version
	updated, changed, err := a.Service.LinkIncidentCause(r.Context(), req)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !a.checkSubjects(w, r, p, "work.incident_cause.link", updated.ID, updated.Goal.SubjectRefs) {
		return
	}
	outcome := "unchanged"
	if changed {
		outcome = "applied"
	}
	a.audit(r.Context(), p, "work.incident_cause.link", "work", target.ID, outcome, map[string]any{
		"incident_id": req.IncidentID, "action_id": req.ActionID, "expected_version": version, "version": updated.Version})
	etag(w, updated.Version)
	writeJSON(w, http.StatusOK, updated)
}

// workView assembles the unified lifecycle view of a Work.
func (a *API) workView(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	var v protocol.View
	id := r.PathValue("id")
	err := a.Store.WithWorkView(ctx, func(ledger workview.Ledger) error {
		var err error
		v, err = workview.Project(ctx, ledger, p.Tenant, id, a.Clock.Now().UTC(), p.AllowsResource)
		if err != nil {
			return err
		}
		return historyScope(ctx, ledger, p, id)
	})
	if errors.Is(err, incident.ErrScope) || errors.Is(err, work.ErrResourceScope) {
		a.outOfScope(w, r, p, "work.view", "work", id, "the Work or a related resource is outside the caller's scope")
		return
	}
	if err != nil {
		a.fail(w, r, err)
		return
	}
	etag(w, v.Work.Version)
	writeJSON(w, http.StatusOK, v)
}

func (a *API) createImprovements(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	src, err := a.Store.GetWork(r.Context(), p.Tenant, r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	for _, ref := range src.Goal.SubjectRefs {
		if !p.AllowsResource(ref) {
			a.outOfScope(w, r, p, "work.improvements", "work", src.ID, "the Work is outside the caller's scope")
			return
		}
	}
	var req struct {
		// Items overrides the follow-ups derived from the postmortem report.
		Items []orchestration.Improvement `json:"items,omitempty"`
	}
	if !decode(w, r, &req) {
		return
	}
	if len(req.Items) == 0 {
		if a.Postmortems == nil {
			writeErr(w, http.StatusServiceUnavailable, "disabled", "postmortem reports are not configured; pass items")
			return
		}
		rep, err := a.Postmortems.Build(r.Context(), p.Tenant, src.ID)
		if err != nil {
			a.fail(w, r, err)
			return
		}
		if !a.checkHistory(w, r, p, src.ID) {
			return
		}
		for _, f := range rep.FollowUps {
			req.Items = append(req.Items, orchestration.Improvement{Title: f.Title, Why: f.Why, Priority: f.Priority})
		}
		if len(req.Items) == 0 {
			writeJSON(w, http.StatusOK, map[string]any{"items": []any{}, "note": "the report derived no follow-ups"})
			return
		}
	}
	works, err := a.Service.CreateImprovements(r.Context(), src, p.Subject, req.Items)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.audit(r.Context(), p, "work.improvements", "work", src.ID, "applied", map[string]any{"count": len(works)})
	writeJSON(w, http.StatusCreated, map[string]any{"items": works})
}
