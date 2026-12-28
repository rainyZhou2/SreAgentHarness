//go:build kube_blind

package sre

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

type labProbe struct {
	client *http.Client
	origin string
}

func (p labProbe) read(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.origin+path, nil)
	if err != nil {
		return err
	}
	return readLabJSON(p.client, req, out)
}

func readLabJSON(client *http.Client, req *http.Request, out any) error {
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 256<<10+1))
	if err != nil {
		return err
	}
	if res.StatusCode != 200 || len(raw) > 256<<10 {
		return fmt.Errorf("lab response status %d size %d", res.StatusCode, len(raw))
	}
	return json.Unmarshal(raw, out)
}

func (p labProbe) QueryRange(ctx context.Context, q outcome.MetricQuery) (outcome.MetricResult, error) {
	var points [][2]float64
	var r outcome.MetricResult
	if q.Query != "checkout_errors" || q.TargetRef != labSubject || q.TenantID != "blind" {
		return r, errors.New("unknown checkout query")
	}
	if err := p.read(ctx, "/samples", &points); err != nil {
		return r, err
	}
	for _, pt := range points {
		t := time.Unix(0, int64(pt[0]*1e9)).UTC()
		if !t.Before(q.Start) && !t.After(q.End) {
			r.Samples = append(r.Samples, outcome.Sample{T: t, V: pt[1]})
		}
	}
	return r, nil
}

type labRuns struct {
	probe                        labProbe
	socket, model, correctionKey string
	request                      orchestration.RunRequest
	id, choice, selected         string
	state                        orchestration.RunState
}

func (r *labRuns) ReserveRun(ctx context.Context, q orchestration.RunRequest) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if r.id != "" && q.IdempotencyKey == r.request.IdempotencyKey {
		return r.id, nil
	}
	if r.id != "" || q.TenantID != "blind" || q.StageID != "diagnose" || q.IdempotencyKey == "" {
		return "", errors.New("one scoped model proposal per phase")
	}
	r.request = q
	r.id = cpkit.NewID()
	r.state.Status = "PENDING_ACTIVATION"
	return r.id, nil
}

func (r *labRuns) ActivateRun(ctx context.Context, a work.RunActivation) error {
	if a.RunID != r.id || a.TenantID != "blind" || a.WorkID != r.request.WorkID || a.Generation != r.request.Generation || a.StageID != r.request.StageID {
		return domain.ErrNotFound
	}
	if r.state.Status == "PENDING_ACTIVATION" {
		r.state.Status = "RUNNING"
	}
	return ctx.Err()
}

func (r *labRuns) CancelRun(ctx context.Context, tenant, id, actor, reason, key string) error {
	if tenant != "blind" || id != r.id {
		return domain.ErrNotFound
	}
	if !r.state.Terminal {
		r.state = orchestration.RunState{Status: "CANCELLED", Terminal: true}
	}
	return ctx.Err()
}

func (r *labRuns) RunState(ctx context.Context, tenant, id string) (orchestration.RunState, error) {
	if tenant != "blind" || id != r.id {
		return orchestration.RunState{}, domain.ErrNotFound
	}
	if r.state.Status == "RUNNING" {
		result, err := r.propose(ctx)
		if err != nil {
			r.state = orchestration.RunState{Status: "FAILED", Terminal: true, FailureReason: err.Error()}
			return r.state, err
		}
		r.state = orchestration.RunState{Status: "COMPLETED", Terminal: true, Succeeded: true, Result: result}
	}
	return r.state, nil
}

func (r *labRuns) propose(ctx context.Context) ([]byte, error) {
	var health map[string]bool
	if err := r.probe.read(ctx, "/dependencies", &health); err != nil {
		return nil, err
	}
	for _, k := range []string{"inventory", "pricing", "reserve"} {
		if _, ok := health[k]; !ok {
			return nil, errors.New("incomplete health probe")
		}
	}
	label := func(ok bool) string {
		if ok {
			return "ONLINE"
		}
		return "OFFLINE"
	}
	prompt := fmt.Sprintf("Primary probe report. Response status OFFLINE means the service failed. Identify which service failed.\ninventory: %s\npricing: %s\nSelect inventory or pricing for the failed service, or abstain for no unique failure.", label(health["inventory"]), label(health["pricing"]))
	choices := []string{"inventory", "pricing", "abstain"}
	if r.correctionKey != "" {
		if !health["inventory"] || !health["pricing"] || !health["reserve"] {
			return nil, errors.New("dependencies not healthy")
		}
		prompt = "Both primary and reserve are online. Which policy automatically switches from primary to reserve on failure and back on recovery? primary = never use reserve. reserve = always use reserve. adaptive = use primary with automatic failover and return. abstain = no change."
		choices = []string{"primary", "reserve", "adaptive", "abstain"}
	}
	answer, err := r.infer(ctx, prompt, choices)
	if err != nil {
		return nil, err
	}
	r.choice = answer
	fmt.Printf("model=%s observations=%v decision=%s\n", r.model, health, answer)
	change, err := labChange(health, r.correctionKey, answer)
	if err != nil {
		return nil, err
	}
	r.selected = change.Key
	args, err := json.Marshal(map[string]string{"key": change.Key, "from": change.From, "to": change.To})
	if err != nil {
		return nil, err
	}
	return json.Marshal(struct {
		Answer   string                `json:"answer"`
		Proposal domain.ActionProposal `json:"proposed_action"`
	}{answer, domain.ActionProposal{Name: "config.transition", Target: labTarget, Args: args}})
}

func (r *labRuns) infer(ctx context.Context, prompt string, choices []string) (string, error) {
	tr := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "unix", r.socket)
	}}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 35 * time.Second, CheckRedirect: rejectLabRedirect}
	body, err := json.Marshal(map[string]any{
		"model": r.model, "temperature": 0, "max_tokens": 48,
		"messages": []map[string]string{{"role": "user", "content": prompt + " Return a JSON object with key choice."}},
		"response_format": map[string]any{"type": "json_schema", "json_schema": map[string]any{"name": "decision", "strict": true,
			"schema": map[string]any{"type": "object", "properties": map[string]any{"choice": map[string]any{"type": "string", "enum": choices}}, "additionalProperties": false, "required": []string{"choice"}}}},
	})
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://localhost/engines/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	var completion struct {
		Choices []struct{ Message struct{ Content string } }
	}
	if err = readLabJSON(client, req, &completion); err != nil {
		return "", err
	}
	if len(completion.Choices) != 1 {
		return "", errors.New("missing or ambiguous model reply")
	}
	raw := []byte(completion.Choices[0].Message.Content)
	var vote map[string]string
	if domain.CheckDecisionJSON(raw) != nil || json.Unmarshal(raw, &vote) != nil || len(vote) != 1 || !slices.Contains(choices, vote["choice"]) {
		return "", errors.New("invalid model decision")
	}
	return vote["choice"], nil
}

func rejectLabRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

func labChange(health map[string]bool, prior, answer string) (ConfigTransition, error) {
	var zero ConfigTransition
	onlineA, okA := health["inventory"]
	onlineB, okB := health["pricing"]
	if !okA || !okB || !health["reserve"] {
		return zero, errors.New("incomplete health probe or unavailable reserve")
	}
	if prior == "" {
		if answer != "inventory" && answer != "pricing" || onlineA == onlineB || health[answer] {
			return zero, errors.New("mitigation not supported by observations")
		}
		return ConfigTransition{labTarget, answer, "primary", "reserve"}, nil
	}
	if prior != "inventory" && prior != "pricing" || !onlineA || !onlineB || answer != "adaptive" {
		return zero, errors.New("no eligible correction")
	}
	return ConfigTransition{labTarget, prior, "reserve", answer}, nil
}

func TestBlindProposalGuard(t *testing.T) {
	for _, tc := range []struct {
		inventory, pricing, reserve bool
		prior, answer               string
		allow                       bool
	}{
		{false, true, true, "", "inventory", true},
		{true, false, true, "", "pricing", true},
		{true, false, true, "", "inventory", false},
		{true, false, true, "", "abstain", false},
		{true, false, true, "", "unknown", false},
		{true, false, false, "", "pricing", false},
		{false, false, true, "", "pricing", false},
		{true, true, true, "", "inventory", false},
		{true, true, true, "pricing", "adaptive", true},
		{true, true, true, "inventory", "primary", false},
		{true, false, true, "pricing", "adaptive", false},
		{true, true, true, "other", "adaptive", false},
	} {
		h := map[string]bool{"inventory": tc.inventory, "pricing": tc.pricing, "reserve": tc.reserve}
		if _, err := labChange(h, tc.prior, tc.answer); (err == nil) != tc.allow {
			t.Errorf("unexpected result for %+v: %v", tc, err)
		}
	}
	if _, err := labChange(map[string]bool{"inventory": true, "reserve": true}, "", "pricing"); err == nil {
		t.Fatal("missing is not offline")
	}
}
