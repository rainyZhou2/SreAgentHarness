package workapi

import "net/http"

func (a *API) compensate(w http.ResponseWriter, r *http.Request) {
	p, ok := principal(w, r)
	if !ok || !a.actionsEnabled(w) {
		return
	}
	ctx := r.Context()
	original, err := a.Store.GetAction(ctx, p.Tenant, r.PathValue("id"))
	if err != nil {
		a.fail(w, r, err)
		return
	}
	if !p.AllowsResource(original.TargetRef) || !p.AllowsResource(original.LockKey()) || !p.AllowsRisk(string(original.Risk)) {
		a.outOfScope(w, r, p, "action.compensate", "action", original.ID, "the action is outside the caller's scope")
		return
	}
	wk, err := a.Store.GetWork(ctx, p.Tenant, original.WorkID)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	stage, current := wk.CurrentStage()
	if !current || wk.Status.Terminal() || stage.ID != original.StageID || wk.Generation != original.Generation {
		writeErr(w, http.StatusConflict, "invalid_action_state", "the original action is no longer in the current Work stage")
		return
	}
	rec, comp, err := a.Actions.ProposeCompensation(ctx, p.Tenant, original.ID, p.Subject, wk.Goal.Constraints.ProductionWrites)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	a.audit(ctx, p, "action.compensate", "action", rec.ID, "allowed", map[string]any{"compensation_id": comp.ID})
	writeJSON(w, http.StatusOK, comp)
}
