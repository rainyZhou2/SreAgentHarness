package workapi

import (
	"context"
	"net/http"
	"time"

	"go-sre-harness/internal/reliability"
)

func (a *API) recordServiceWindow(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	var v reliability.Window
	if !decode(w, r, &v) {
		return
	}
	if !p.AllowsResource(v.Service) {
		a.outOfScope(w, r, p, "reliability.record", "service", v.Service, "resource scope")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	created, err := a.Store.PutServiceWindow(ctx, p.Tenant, p.Subject, v)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	a.audit(ctx, p, "reliability.record", "service", v.Service, "ok", map[string]any{"start": v.Start.UTC(), "source": v.Source, "created": created})
	writeJSON(w, status, map[string]bool{"created": created})
}

func (a *API) serviceReliability(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	service := r.URL.Query().Get("service")
	if !p.AllowsResource(service) {
		a.outOfScope(w, r, p, "reliability.read", "service", service, "resource scope")
		return
	}
	until, ok := queryTime(w, r, "until", a.Clock.Now().UTC().Truncate(time.Hour))
	if !ok {
		return
	}
	from, ok := queryTime(w, r, "from", until.Add(-7*24*time.Hour))
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	report, err := a.Store.ServiceReliability(ctx, p.Tenant, reliability.Period{Service: service, From: from, Until: until}, p.AllowsResource)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, report)
}
