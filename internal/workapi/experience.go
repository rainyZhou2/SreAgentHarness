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
	root, d, err := a.Store.IncidentDetail(ctx, p.Tenant, r.PathValue("id"), a.Clock.Now(), r.Method == http.MethodGet)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !visibleSample(p, d.Sample) {
		a.outOfScope(w, r, p, "incident.experience", "work", root.ID, "resource scope")
		return
	}
	if r.Method == http.MethodGet {
		if err := d.LoadObservations(ctx, p.Tenant, a.IncidentObservations); err != nil {
			a.fail(w, r, err)
			return
		}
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
	now := a.Clock.Now()
	filter := experience.Query{Tenant: p.Tenant, Kind: work.KindIncident, Subject: q.Get("subject"), Through: now, Visible: func(s experience.Sample) bool { return visibleSample(p, s) }}
	if p.Scope != nil {
		filter.Resources = p.Scope.Resources
	}
	if kind := q.Get("kind"); kind != "" {
		filter.Kind = work.Kind(kind)
		if filter.Kind != work.KindIncident && filter.Kind != work.KindAIInfra {
			a.fail(w, r, work.ErrInvalid)
			return
		}
	}
	if filter.Subject != "" && !p.AllowsResource(filter.Subject) {
		a.outOfScope(w, r, p, "incident.metrics", "subject", filter.Subject, "resource scope")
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
		filter.From = from
	} else if scope == "page" && !q.Has("from") {
		filter.Limit = queryInt(r, "limit", 20, 50)
		id := q.Get("before_id")
		if q.Get("before_updated") != "" || id != "" {
			if !cpkit.ValidID(id) || q.Get("before_updated") == "" {
				a.fail(w, r, work.ErrInvalid)
				return
			}
			updated, ok := queryTime(w, r, "before_updated", time.Time{})
			if !ok {
				return
			}
			filter.Before = &experience.Cursor{ID: id, Updated: updated}
		}
	} else {
		a.fail(w, r, work.ErrInvalid)
		return
	}
	report, err := a.Store.IncidentReport(ctx, filter)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	resp := map[string]any{"report": report, "as_of": now, "scope": scope}
	if report.Next != nil {
		resp["next"] = report.Next
	}
	writeJSON(w, http.StatusOK, resp)
}
