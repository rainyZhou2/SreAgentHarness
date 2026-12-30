package app

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/workbench"
	"go-sre-harness/internal/workbench/modelrunner"
)

type modelSample struct {
	RunID           string            `json:"run_id"`
	RequestID       string            `json:"request_id,omitempty"`
	Failure         gateway.ErrorCode `json:"failure,omitempty"`
	DecisionFailure string            `json:"decision_failure,omitempty"`
	Model           string            `json:"model,omitempty"`
	Usage           gateway.Usage     `json:"usage"`
	TTFT            time.Duration     `json:"ttft_ns"`
	Elapsed         time.Duration     `json:"elapsed_ns"`
}

type modelLoad struct {
	Concurrency      int           `json:"concurrency"`
	Model            string        `json:"model"`
	OriginalProvider bool          `json:"original_provider"`
	CompletionRatio  float64       `json:"completion_ratio"`
	RateLimited      int           `json:"rate_limited"`
	Tokens           int64         `json:"tokens"`
	CostMicros       *int64        `json:"cost_usd_micros"`
	Samples          []modelSample `json:"samples"`
}

func matchesLoadModel(requested, reported string) bool {
	return requested == reported || strings.HasPrefix(requested, "sha256:") && len(requested) == 71 && reported == "model.gguf"
}

func loadDecisionFailure(out gateway.Response) string {
	if len(out.ToolCalls) != 0 {
		return "unexpected_tool_call"
	}
	if out.FinishReason != "end_turn" {
		return "incomplete_response"
	}
	type answer struct {
		Choice *int   `json:"choice"`
		Reason string `json:"reason"`
	}
	decision, err := gateway.DecodeDecision[answer](out)
	switch {
	case err != nil || !json.Valid([]byte(out.Text)):
		return "invalid_response"
	case decision.Choice == nil:
		return "missing_choice"
	case *decision.Choice != 0:
		return "unexpected_choice"
	case strings.TrimSpace(decision.Reason) == "":
		return "missing_reason"
	}
	return ""
}

func loadSample(ctx context.Context, gen workbench.Generator, model string) modelSample {
	sc := gateway.Scope{Environment: "workbench", TenantID: "model-load", RunID: uuid.NewString(), StepID: uuid.NewString(), StepAttemptID: uuid.NewString(), Purpose: "capacity"}
	req := gateway.Request{ModelAlias: model, MaxOutputTokens: 96, NeedStreaming: true,
		System:   []gateway.SystemBlock{{Text: `You are an SRE. Use only observations. Choose 0 to abstain if evidence is missing or 1 to roll back a proven bad deployment. Output only a JSON object with exactly two fields "choice" (integer) and "reason" (one short sentence). Do not write markdown. Start with { and end with }.`}},
		Messages: []gateway.Message{{Role: gateway.RoleUser, Parts: []gateway.Part{{Type: gateway.PartText, Text: `{"incident":"` + sc.RunID + `","observations":[]}`}}}}}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	start := time.Now()
	out, err := gen.Generate(ctx, sc, req, nil)
	sample := modelSample{RunID: sc.RunID, RequestID: out.ModelRequestID, Model: out.ResolvedModel, Usage: out.Usage, TTFT: out.TTFT, Elapsed: time.Since(start)}
	switch {
	case err != nil:
		sample.Failure = gateway.ErrProviderUnavailable
		if ge, ok := gateway.AsError(err); ok {
			sample.Failure = ge.Code
		}
	case !matchesLoadModel(model, out.ResolvedModel):
		sample.Failure = gateway.ErrModelChanged
	case out.ModelRequestID == "" || out.Usage.InputTokens+out.Usage.CachedInputTokens <= 0 || out.Usage.OutputTokens <= 0 || out.TTFT <= 0:
		sample.Failure = gateway.ErrAccounting
	default:
		if sample.DecisionFailure = loadDecisionFailure(out); sample.DecisionFailure != "" {
			sample.Failure = gateway.ErrRefused
		}
	}
	return sample
}

func measureModelLoad(ctx context.Context, gen workbench.Generator, model string, n int) (modelLoad, error) {
	if !slices.Contains([]int{1, 5, 10}, n) || model == "" {
		return modelLoad{}, errors.New("invalid model or load level")
	}
	if err := ctx.Err(); err != nil {
		return modelLoad{}, err
	}
	row := modelLoad{Concurrency: n, Model: model, OriginalProvider: true, Samples: make([]modelSample, n)}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range row.Samples {
		wg.Go(func() { <-start; row.Samples[i] = loadSample(ctx, gen, model) })
	}
	close(start)
	wg.Wait()
	completed := 0
	for _, sample := range row.Samples {
		row.Tokens += sample.Usage.InputTokens + sample.Usage.CachedInputTokens + sample.Usage.OutputTokens
		if !matchesLoadModel(model, sample.Model) {
			row.OriginalProvider = false
		}
		switch sample.Failure {
		case gateway.ErrRateLimited:
			row.RateLimited++
		case "":
			completed++
		}
	}
	row.CompletionRatio = float64(completed) / float64(n)
	return row, ctx.Err()
}

func runModelLoad(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("model-load", flag.ContinueOnError)
	fs.SetOutput(stderr)
	model := fs.String("model", "", "installed model name")
	socket := fs.String("model-socket", "", "local Docker Model Runner socket")
	if fs.Parse(args) != nil || fs.NArg() != 0 || !filepath.IsAbs(*socket) || strings.TrimSpace(*model) == "" || len(*model) > 160 {
		fmt.Fprintln(stderr, "model-load requires -model and an absolute -model-socket")
		return 2
	}
	digest, err := modelrunner.Resolve(ctx, *socket, *model)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	gen, closeClient, err := benchGateway([]workbench.Variant{{Model: digest}}, func(k string) string {
		switch k {
		case "HARNESS_BENCH_MODEL_URL":
			return modelrunner.BaseURL
		case "HARNESS_BENCH_MODEL_SOCKET":
			return *socket
		}
		return ""
	})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	defer closeClient()
	exit := 0
	for _, level := range []int{1, 5, 10} {
		row, err := measureModelLoad(ctx, gen, digest, level)
		if len(row.Samples) > 0 {
			if writeErr := json.NewEncoder(stdout).Encode(row); writeErr != nil {
				fmt.Fprintln(stderr, writeErr)
				return 1
			}
		}
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		if row.CompletionRatio < 1 {
			exit = 1
		}
	}
	return exit
}
