package workbench

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/workbench/forkinput"
)

const (
	ForkMaxOutput  = 128
	ForkTimeout    = 60 * time.Second
	forkInputLimit = 8192
)

type ForkModel struct {
	Model  string `json:"model"`
	Digest string `json:"model_digest,omitempty"`
}

func (m ForkModel) ID() string { return firstNonEmpty(m.Digest, m.Model) }

type ForkInference struct {
	ForkModel
	ReportedModel string `json:"reported_model,omitempty"`
	State         string `json:"state"`

	Started      time.Time      `json:"started_at"`
	InputHash    string         `json:"input_hash"`
	MaxOutput    int            `json:"max_output_tokens"`
	Request      string         `json:"request_id,omitempty"`
	Attempt      string         `json:"attempt_id,omitempty"`
	ResponseHash string         `json:"response_hash,omitempty"`
	Usage        *gateway.Usage `json:"usage"`
	CostMicros   *int64         `json:"cost_usd_micros"`
	Elapsed      time.Duration  `json:"elapsed_ns,omitempty"`
	TTFT         time.Duration  `json:"ttft_ns,omitempty"`
	Decision     string         `json:"decision,omitempty"`
	Failure      string         `json:"failure,omitempty"`
}

type ForkJournal interface {
	Begin(ForkReport) error
	Finish(ForkReport) error
}

var forkModelName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]*(/[A-Za-z0-9][A-Za-z0-9._+-]*)*(:[A-Za-z0-9][A-Za-z0-9._+-]*)?$`)

const forkInstruction = `Review this redacted SRE trace at the committed cutoff. Pick the most useful next read-only diagnostic check. "unknown" means missing evidence. No incident facts or actions can be inferred from a successful tool call. Choices: 1 compare tool contracts, 2 check observation time windows, 3 compare input parameters, 4 review errors, 5 compare responses, 6 request independent evidence. Return only one JSON object with one integer field "choice" from 1 to 6.`

func (r *ForkReport) forkRequest(model ForkModel) (gateway.Request, error) {
	var req gateway.Request
	if len(model.Model) > 128 || !forkModelName.MatchString(model.Model) || model.Digest != "" && !forkinput.ValidDigest(model.Digest) {
		return req, errors.New("invalid local model name")
	}
	if len(r.Calls) == 0 || len(r.Calls) > 32 {
		return req, errors.New("local review needs 1 to 32 recorded calls")
	}
	// The model receives only per-run aliases, relative positions, closed categories and change flags.
	r.aliasCalls()
	type observation struct {
		Step         int    `json:"step"`
		Tool         string `json:"tool"`
		Version      string `json:"version"`
		Outcome      string `json:"outcome"`
		Window       string `json:"window"`
		OtherOutcome string `json:"other_outcome,omitempty"`
		OtherWindow  string `json:"other_window,omitempty"`
		Presence     string `json:"presence"`
		Arguments    bool   `json:"arguments_changed,omitempty"`
		Response     bool   `json:"response_changed,omitempty"`
		Contract     bool   `json:"contract_changed,omitempty"`
	}
	for _, status := range []string{r.ThroughStatus, r.OtherStatus} {
		if status != "" && status != "SUCCEEDED" && status != "FAILED" {
			return req, errors.New("invalid committed status")
		}
	}
	trace := struct {
		Status      string        `json:"cutoff_status,omitempty"`
		OtherStatus string        `json:"other_cutoff_status,omitempty"`
		Calls       []observation `json:"calls"`
	}{r.ThroughStatus, r.OtherStatus, make([]observation, len(r.Calls))}
	var step int
	for i, call := range r.Calls {
		for _, v := range []string{call.Outcome, call.OtherOutcome} {
			switch v {
			case "", "ok", "error", "denied", "rejected", "expired", "failed", "timeout", "unknown", "blocked":
			default:
				return req, fmt.Errorf("step %d: unrecognized committed outcome", call.Step)
			}
		}
		windows := []string{"included", "unknown", "missing"}
		if call.Outcome == "" || !slices.Contains([]string{"both", "added", "removed"}, call.Presence) ||
			!slices.Contains(windows, call.Window) || call.OtherWindow != "" && !slices.Contains(windows, call.OtherWindow) {
			return req, fmt.Errorf("step %d: invalid presence, outcome or time window", call.Step)
		}
		if i == 0 || call.Step != r.Calls[i-1].Step {
			step++
		}
		trace.Calls[i] = observation{
			Step: step, Tool: call.Tool, Version: call.Version, Outcome: call.Outcome, Window: call.Window,
			OtherOutcome: call.OtherOutcome, OtherWindow: call.OtherWindow, Presence: call.Presence,
			Arguments: call.ArgsChanged, Response: call.OutputChanged, Contract: call.ContractChanged,
		}
	}
	body, err := json.Marshal(trace)
	if err != nil {
		return req, err
	}
	req = gateway.Request{ModelAlias: model.ID(), NeedStreaming: true, MaxOutputTokens: ForkMaxOutput,
		System:   []gateway.SystemBlock{{Text: forkInstruction}},
		Messages: []gateway.Message{{Role: gateway.RoleUser, Parts: []gateway.Part{{Type: gateway.PartText, Text: string(body)}}}},
	}
	if len(body)+len(forkInstruction) > forkInputLimit {
		return gateway.Request{}, errors.New("local review exceeds input byte budget")
	}
	return req, nil
}

// Review takes one isolated turn. Only a validated diagnostic category survives the turn.
func (r *ForkReport) Review(ctx context.Context, model ForkModel, gen Generator, journal ForkJournal) error {
	if gen == nil || journal == nil || r.Inference != nil || !cpkit.ValidID(r.Run) {
		return errors.New("expected a fresh isolated fork")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	req, err := r.forkRequest(model)
	if err != nil {
		return err
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(ctx, ForkTimeout)
	defer cancel()
	info := &ForkInference{State: "SENDING", Started: start.UTC(), ForkModel: model, InputHash: cpkit.MustHash(req), MaxOutput: ForkMaxOutput}
	r.Inference = info
	if err := journal.Begin(*r); err != nil {
		r.Inference = nil
		return err
	}
	scope := gateway.Scope{TenantID: "sandbox", RunID: r.Run, StepID: cpkit.NewID(), StepAttemptID: cpkit.NewID(), Environment: "fork", Purpose: "review"}
	var resolved string
	response, err := gen.Generate(ctx, scope, req, func(event gateway.Event) {
		switch event.Type {
		case gateway.EvStarted:
			info.Request = event.ModelRequestID
			resolved = event.ResolvedModel
		case gateway.EvUsage:
			if event.Usage != nil {
				u := *event.Usage
				info.Usage = &u
			}
		}
	})
	info.Elapsed = time.Since(start)
	if err != nil {
		info.State, info.Failure = "UNKNOWN", "PROVIDER_ERROR"
		if ge, ok := gateway.AsError(err); ok {
			info.Failure = string(ge.Code)
			if ge.Delivery == gateway.NotSent || ge.Delivery == gateway.RejectedNoCharge {
				info.State = "FAILED"
			}
		}
	} else {
		info.accept(response, resolved)
	}
	var failure error
	if info.Failure != "" {
		failure = fmt.Errorf("local model fork: %s", info.Failure)
	}
	if err := journal.Finish(*r); err != nil {
		info.State, info.Failure, info.Decision = "UNKNOWN", "LEDGER_INCOMPLETE", ""
		return errors.Join(failure, err)
	}
	return failure
}

func (f *ForkInference) accept(response gateway.Response, resolved string) {
	f.Request, f.Attempt, f.TTFT = response.ModelRequestID, response.AttemptID, response.TTFT
	f.ResponseHash = cpkit.HashBytes([]byte(response.Text))
	f.State = "FAILED"
	u := response.Usage
	if resolved != response.ResolvedModel || resolved != f.ID() && !(f.Digest != "" && resolved == "model.gguf") {
		f.Failure = "MODEL_MISMATCH"
		return
	}
	f.ReportedModel = resolved
	if u.InputTokens < 0 || u.CachedInputTokens < 0 || u.OutputTokens <= 0 || u.InputTokens == 0 && u.CachedInputTokens == 0 {
		f.State, f.Failure = "UNKNOWN", "USAGE_UNKNOWN"
		return
	}
	f.Usage = &u
	if u.InputTokens > forkInputLimit || u.CachedInputTokens > forkInputLimit-u.InputTokens || u.OutputTokens > ForkMaxOutput {
		f.Failure = "TOKEN_LIMIT_EXCEEDED"
		return
	}
	decision, err := gateway.DecodeDecision[struct {
		Choice int `json:"choice"`
	}](response)
	checks := [...]string{"compare_contracts", "check_time_windows", "compare_arguments", "review_errors", "compare_responses", "collect_evidence"}
	if err != nil || decision.Choice < 1 || decision.Choice > len(checks) {
		f.Failure = "INVALID_DECISION"
		return
	}
	f.State, f.Decision = "SUCCEEDED", checks[decision.Choice-1]
}
