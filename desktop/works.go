package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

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
	c, err := a.c()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(a.ctx, 30*time.Second)
	defer cancel()
	get := func(path string) (map[string]any, error) {
		var out map[string]any
		err := c.Get(ctx, path, &out)
		return out, err
	}
	base := "/api/works/" + url.PathEscape(id)
	w, err := get(base)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"work": w}
	errs := map[string]string{}
	for key, path := range map[string]string{
		"view":       base + "/view",
		"events":     base + "/events?limit=500",
		"actions":    base + "/actions?include=approval_cards",
		"outcomes":   base + "/outcomes",
		"hypotheses": base + "/hypotheses",
		"evaluation": base + "/evaluation",
	} {
		v, err := get(path)
		if err != nil {
			errs[key] = "unavailable"
			continue
		}
		if key == "view" {
			out[key] = v
			continue
		}
		out[key] = v["items"]
		if key == "actions" {
			cards, included := v["approval_cards"]
			if !included {
				cards = pendingApprovalCards(asList(v["items"]), get)
			}
			out["approval_cards"] = cards
		}
	}
	if len(errs) > 0 {
		out["errors"] = errs
	}
	// Attach root incident 4-dimension attribution & invalidated strategy warnings when available.
	kind, _ := w["kind"].(string)
	parentID, _ := w["parent_work_id"].(string)
	if (kind == "incident" || kind == "ai_infra") && parentID == "" {
		if exp, xerr := get(base + "/experience"); xerr == nil && exp != nil {
			out["experience"] = exp
		}
		q := url.Values{}
		if kind != "" {
			q.Set("kind", kind)
		}
		if metricsResp, merr := get("/api/incident-metrics?" + q.Encode()); merr == nil && metricsResp != nil {
			if rep, ok := metricsResp["report"].(map[string]any); ok {
				if inv, ok := rep["invalidated_recommendations"]; ok && inv != nil {
					out["invalidated_recommendations"] = inv
				}
			}
		}
	}
	return out, nil
}

// Servers without inline cards only need separate reads for pending decisions.
func pendingApprovalCards(actions []any, get func(string) (map[string]any, error)) map[string]any {
	cards := map[string]any{}
	for _, item := range actions {
		rec, _ := item.(map[string]any)
		id, _ := rec["id"].(string)
		if rec["state"] != "WAITING_APPROVAL" || id == "" {
			continue
		}
		card, err := get("/api/actions/" + url.PathEscape(id) + "/approval-card")
		if err == nil {
			cards[id] = card
		}
	}
	return cards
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
	if expectedVersion <= 0 {
		return nil, errors.New(a.tr("reload the Work before making a change", "请刷新任务后重试"))
	}
	h := http.Header{}
	h.Set("If-Match", strconv.Quote(strconv.FormatInt(expectedVersion, 10)))
	var out map[string]any
	if err := c.DoWith(a.ctx, http.MethodPost, "/api/works/"+url.PathEscape(id)+"/commands", h, body, &out); err != nil {
		a.logEvent("warn", "work command failed")
		return nil, err
	}
	return out, nil
}

// DecideAction approves or rejects a controlled action. The intent hash
// binds the decision to the plan the user saw.
func (a *App) DecideAction(actionID string, approve bool, intentHash, comment string) (map[string]any, error) {
	if strings.TrimSpace(actionID) == "" || strings.TrimSpace(intentHash) == "" {
		return nil, errors.New(a.tr("action and intent hash are required", "缺少动作或意图摘要"))
	}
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
