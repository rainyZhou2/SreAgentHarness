package workapi

import (
	"context"
	"net/http"
	"time"

	"go-sre-harness/internal/auth"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/experience"
	"go-sre-harness/internal/work"
)

func visibleSample(p auth.Principal, s experience.Sample) bool {
	for _, ref := range s.Scope {
		if !p.AllowsResource(ref) {
			return false
		}
	}
	for _, c := range s.Actions {
		if !p.AllowsResource(c.Target) {
			return false
		}
	}
	return true
}

func (a *API) incidentSample(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	root, err := a.Store.GetWork(ctx, p.Tenant, r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	src := experience.Source{Ledger: a.Store, Observations: a.IncidentObservations}
	d, err := src.Read(ctx, root, a.Clock.Now(), r.Method == http.MethodGet)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !visibleSample(p, d.Sample) {
		a.outOfScope(w, r, p, "incident.experience", "work", root.ID, "resource scope")
		return
	}
	if r.Method == http.MethodGet {
		for _, obs := range d.Observations {
			if !p.AllowsResource(obs.Service) {
				a.outOfScope(w, r, p, "incident.experience", "work", root.ID, "observation scope")
				return
			}
			for _, opt := range obs.Plans {
				if !p.AllowsResource(opt.Target) {
					a.outOfScope(w, r, p, "incident.experience", "work", root.ID, "plan scope")
					return
				}
			}
		}
		writeJSON(w, http.StatusOK, d)
		return
	}
	for _, c := range d.Actions {
		if c.Applied && !p.AllowsRisk(c.Risk) {
			a.outOfScope(w, r, p, "incident.review", "work", root.ID, "risk scope")
			return
		}
	}
	var review experience.Assessment
	if !decode(w, r, &review) {
		return
	}
	if review.Fingerprint != d.Fingerprint {
		a.fail(w, r, work.ErrVersionConflict)
		return
	}
	if err = d.ValidateReview(review.Review); err != nil {
		a.fail(w, r, err)
		return
	}
	seq, err := a.Store.ReviewIncident(ctx, root, p.Subject, review)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.audit(ctx, p, "incident.review", "work", root.ID, "ok", map[string]any{"seq": seq, "fingerprint": d.Fingerprint})
	writeJSON(w, http.StatusOK, map[string]any{"review_seq": seq})
}

func (a *API) incidentMetrics(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()
	q := r.URL.Query()
	f := work.Filter{RootOnly: true, TenantID: p.Tenant, Kind: work.KindIncident, Status: []work.Status{work.StatusSucceeded, work.StatusFailed}, Subject: q.Get("subject"), Limit: queryInt(r, "limit", 20, 50), BeforeID: q.Get("before_id")}
	if kind := q.Get("kind"); kind != "" {
		f.Kind = work.Kind(kind)
		if f.Kind != work.KindIncident && f.Kind != work.KindAIInfra {
			a.fail(w, r, work.ErrInvalid)
			return
		}
	}
	if f.Subject != "" && !p.AllowsResource(f.Subject) {
		a.outOfScope(w, r, p, "incident.metrics", "subject", f.Subject, "resource scope")
		return
	}
	scope := q.Get("scope")
	if scope == "" {
		scope = "all"
		if q.Has("limit") || q.Has("before_updated") || q.Has("before_id") {
			scope = "page"
		}
	}
	if scope == "all" {
		if q.Has("limit") || q.Has("before_id") || q.Has("before_updated") {
			a.fail(w, r, work.ErrInvalid)
			return
		}
		from, ok := queryTime(w, r, "from", time.Time{})
		if !ok {
			return
		}
		now := a.Clock.Now()
		report, err := a.Store.IncidentReport(ctx, experience.Query{Tenant: p.Tenant, Kind: f.Kind, Subject: f.Subject, From: from, Through: now, Visible: func(s experience.Sample) bool { return visibleSample(p, s) }})
		if err != nil {
			a.fail(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"scope": "all", "report": report, "as_of": now})
		return
	}
	if scope != "page" || q.Has("from") {
		a.fail(w, r, work.ErrInvalid)
		return
	}
	if q.Get("before_updated") != "" || f.BeforeID != "" {
		if !cpkit.ValidID(f.BeforeID) || q.Get("before_updated") == "" {
			a.fail(w, r, work.ErrInvalid)
			return
		}
		t, ok := queryTime(w, r, "before_updated", time.Time{})
		if !ok {
			return
		}
		f.BeforeUpdated = &t
	}
	roots, err := a.Store.ListWorks(ctx, f)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	src := experience.Source{Ledger: a.Store}
	now := a.Clock.Now()
	var samples []experience.Sample
	for _, root := range roots {
		if root.ParentID != "" {
			continue
		}
		d, err := src.Read(ctx, root, now, false)
		if err != nil {
			a.fail(w, r, err)
			return
		}
		if visibleSample(p, d.Sample) {
			samples = append(samples, d.Sample)
		}
	}
	resp := map[string]any{"report": experience.Summarize(samples), "as_of": now, "scope": "page"}
	if len(roots) == f.Limit {
		last := roots[len(roots)-1]
		resp["next"] = map[string]any{"before_updated": last.UpdatedAt, "before_id": last.ID}
	}
	writeJSON(w, http.StatusOK, resp)
}
