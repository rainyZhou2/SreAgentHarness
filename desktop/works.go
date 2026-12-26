package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"go-sre-harness/desktop/harness"
)

// Works: the continuous-Work views (timeline, action cards, outcome cards).
// Every call goes to the control plane API (/api/works, /api/actions).

// ListWorks lists Works, newest first. status is a comma list (empty: all).
func (a *App) ListWorks(status, kind string, limit int) (map[string]any, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := url.Values{"limit": {strconv.Itoa(limit)}}
	if status = strings.TrimSpace(status); status != "" {
		q.Set("status", status)
	}
	if kind = strings.TrimSpace(kind); kind != "" {
		q.Set("kind", kind)
	}
	return a.get("/api/works?" + q.Encode())
}

func (a *App) ServiceReliability(service string) (map[string]any, error) {
	q := url.Values{"service": {strings.TrimSpace(service)}}
	return a.get("/api/reliability?" + q.Encode())
}

// WorkView gathers everything the Work page shows in one call. Only the
// Work itself is required; optional parts that fail (for example the
// scorecard when the server has no evaluator) are reported in "errors".
func (a *App) WorkView(id string) (map[string]any, error) {
	if strings.TrimSpace(id) == "" {
		return nil, errors.New(a.tr("work id is required", "缺少 Work ID"))
	}
	base := "/api/works/" + url.PathEscape(id)
	w, err := a.get(base)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"work": w}
	errs := map[string]string{}
	for key, path := range map[string]string{
		"view":       base + "/view",
		"events":     base + "/events?limit=500",
		"actions":    base + "/actions",
		"outcomes":   base + "/outcomes",
		"hypotheses": base + "/hypotheses",
		"evidence":   base + "/evidence",
		"runs":       base + "/runs",
		"watches":    base + "/watches",
		"evaluation": base + "/evaluation",
	} {
		v, err := a.get(path)
		if err != nil {
			errs[key] = err.Error()
			continue
		}
		if key == "view" {
			out[key] = v
			continue
		}
		out[key] = v["items"]
	}
	if len(errs) > 0 {
		out["errors"] = errs
	}
	// Enrich actions with structured approval diff cards (optional per action).
	if actionsList, ok := out["actions"].([]any); ok && len(actionsList) > 0 {
		cards := map[string]any{}
		for _, item := range actionsList {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			aid, _ := m["id"].(string)
			if strings.TrimSpace(aid) == "" {
				continue
			}
			if card, cerr := a.get("/api/actions/" + url.PathEscape(aid) + "/approval-card"); cerr == nil && card != nil {
				cards[aid] = card
			}
		}
		if len(cards) > 0 {
			out["approval_cards"] = cards
		}
	}
	// Attach root incident 4-dimension attribution & invalidated strategy warnings when available.
	kind, _ := w["kind"].(string)
	parentID, _ := w["parent_work_id"].(string)
	if (kind == "incident" || kind == "ai_infra") && parentID == "" {
		if exp, xerr := a.get(base + "/experience"); xerr == nil && exp != nil {
			out["experience"] = exp
		}
		q := url.Values{}
		if kind != "" {
			q.Set("kind", kind)
		}
		if metricsResp, merr := a.get("/api/incident-metrics?" + q.Encode()); merr == nil && metricsResp != nil {
			if rep, ok := metricsResp["report"].(map[string]any); ok {
				if inv, ok := rep["invalidated_recommendations"]; ok && inv != nil {
					out["invalidated_recommendations"] = inv
				}
			}
		}
	}
	return out, nil
}

// WorkCommand sends a Work command (pause, resume, cancel, replan, resolve,
// confirm, reopen, wake). expectedVersion guards against stale screens.
func (a *App) WorkCommand(id, typ string, payload map[string]any, expectedVersion int64, reason string) (map[string]any, error) {
	c, err := a.c()
	if err != nil {
		return nil, err
	}
	body := map[string]any{"type": typ}
	if payload != nil {
		body["payload"] = payload
	}
	if reason != "" {
		body["reason"] = reason
	}
	h := http.Header{}
	if expectedVersion <= 0 {
		cur, err := a.get("/api/works/" + url.PathEscape(id))
		if err != nil {
			return nil, err
		}
		if v, ok := cur["version"].(float64); ok && v > 0 {
			expectedVersion = int64(v)
		}
	}
	if expectedVersion > 0 {
		h.Set("If-Match", strconv.Quote(strconv.FormatInt(expectedVersion, 10)))
	}
	var out map[string]any
	if err := c.DoWith(a.ctx, http.MethodPost, "/api/works/"+url.PathEscape(id)+"/commands", h, body, &out); err != nil {
		a.logEvent("warn", "work command %s on %s failed: %v", typ, id, err)
		return nil, err
	}
	return out, nil
}

// ActionApprovalCard returns the structured field diff, dry-run provenance and
// verification window bound to an action's pinned intent hash.
func (a *App) ActionApprovalCard(actionID string) (map[string]any, error) {
	if strings.TrimSpace(actionID) == "" {
		return nil, errors.New(a.tr("action id is required", "缺少 Action ID"))
	}
	return a.get("/api/actions/" + url.PathEscape(actionID) + "/approval-card")
}

// WorkExperience returns the 4-dimension action contribution and review state of a root incident Work.
func (a *App) WorkExperience(id string) (map[string]any, error) {
	if strings.TrimSpace(id) == "" {
		return nil, errors.New(a.tr("work id is required", "缺少 Work ID"))
	}
	return a.get("/api/works/" + url.PathEscape(id) + "/experience")
}

// RecallRunbooks queries active, reviewed, redacted and non-revoked runbooks for the caller's scope.
func (a *App) RecallRunbooks(subject, alertType, environment, fingerprint string, recallOnly bool) (map[string]any, error) {
	q := url.Values{}
	if subject = strings.TrimSpace(subject); subject != "" {
		q.Set("subject", subject)
	}
	if alertType = strings.TrimSpace(alertType); alertType != "" {
		q.Set("alert_type", alertType)
	}
	if environment = strings.TrimSpace(environment); environment != "" {
		q.Set("environment", environment)
	}
	if fingerprint = strings.TrimSpace(fingerprint); fingerprint != "" {
		q.Set("fingerprint", fingerprint)
	}
	if recallOnly {
		q.Set("recall", "true")
	}
	path := "/api/runbooks"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	return a.get(path)
}

// DecideAction approves or rejects a controlled action. The intent hash
// binds the decision to the plan the user saw.
func (a *App) DecideAction(actionID string, approve bool, intentHash, comment string) (map[string]any, error) {
	decision := "approve"
	if !approve {
		decision = "reject"
	}
	return a.post("/api/actions/"+url.PathEscape(actionID)+"/approve",
		map[string]any{"decision": decision, "intent_hash": intentHash, "comment": comment})
}

// ReconcileAction asks the server to inspect an action with an unknown
// effect (read-only; it never re-executes).
func (a *App) ReconcileAction(actionID string) (map[string]any, error) {
	return a.post("/api/actions/"+url.PathEscape(actionID)+"/reconcile", map[string]any{})
}

// ResolveAction records a human's finding for an unresolved effect.
func (a *App) ResolveAction(actionID string, applied bool, comment string) (map[string]any, error) {
	if strings.TrimSpace(comment) == "" {
		return nil, errors.New(a.tr("say what you checked", "请说明你检查了什么"))
	}
	return a.post("/api/actions/"+url.PathEscape(actionID)+"/resolve", map[string]any{"applied": applied, "comment": comment})
}

// WorkPostmortem returns the ledger postmortem of a Work as Markdown.
func (a *App) WorkPostmortem(id string) (string, error) {
	c, err := a.c()
	if err != nil {
		return "", err
	}
	data, _, _, err := c.Download(a.ctx, "/api/works/"+url.PathEscape(id)+"/postmortem?format=markdown", 1<<20)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// CreatePostmortem opens (or returns) the postmortem Work of a closed Work.
func (a *App) CreatePostmortem(id string) (map[string]any, error) {
	c, err := a.c()
	if err != nil {
		return nil, err
	}
	h := http.Header{"Idempotency-Key": {"postmortem:" + id}}
	var out map[string]any
	if err := c.DoWith(a.ctx, http.MethodPost, "/api/works/"+url.PathEscape(id)+"/postmortem", h, nil, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (a *App) post(path string, body any) (map[string]any, error) {
	c, err := a.c()
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := c.Do(a.ctx, http.MethodPost, path, body, &out); err != nil {
		var apiErr *harness.APIError
		if errors.As(err, &apiErr) && apiErr.Status == http.StatusConflict {
			return nil, fmt.Errorf("%s: %w", a.tr("the action changed; reload", "操作已变化，请刷新"), err)
		}
		return nil, err
	}
	return out, nil
}
