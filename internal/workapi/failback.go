package workapi

import (
	"net/http"

	"go-sre-harness/internal/orchestration"
)

func (a *API) recordFailback(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok {
		return
	}
	var sample orchestration.FailbackSample
	if !decode(w, r, &sample) {
		return
	}
	wk, ok := a.readWork(w, r, p)
	if !ok {
		return
	}
	if !a.checkSubjects(w, r, p, "work.failback", wk.ID, []string{sample.Subject, sample.Target}) {
		return
	}
	fact, err := a.Service.RecordFailback(r.Context(), p.Tenant, wk.ID, sample)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.audit(r.Context(), p, "work.failback", "work", wk.ID, "success", map[string]any{"fact_id": fact.ID, "action_id": sample.ActionID, "verdict": fact.Value})
	writeJSON(w, http.StatusOK, fact)
}
