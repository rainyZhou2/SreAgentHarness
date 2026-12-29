package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
)

type InferShiftConfig struct {
	capability.HTTPConfig
	Services map[string]ForecastBinding `json:"services"`
}

type ForecastBinding struct {
	Scope           string `json:"scope"`
	Pool            string `json:"pool"`
	Ingress         string `json:"ingress"`
	TrafficClass    string `json:"traffic_class"`
	PolicyHash      string `json:"policy_hash"`
	CalibrationHash string `json:"calibration_hash"`
}

type forecastSource struct {
	tenant   string
	client   *capability.Client
	bindings map[string]ForecastBinding
}

func bindForecast(tenant string, cfg InferShiftConfig, i *inference) error {
	if tenant == "" || i == nil || len(cfg.Services) == 0 {
		return fmt.Errorf("infershift requires tenant and configured inference services")
	}
	client, err := advisoryClient(cfg.HTTPConfig)
	if err != nil {
		return fmt.Errorf("infershift: %w", err)
	}
	for ref, b := range cfg.Services {
		if _, ok := i.byRef[ref]; !ok || !advisoryID.MatchString(b.Scope) || !advisoryID.MatchString(b.Pool) || !advisoryID.MatchString(b.TrafficClass) || !advisoryID.MatchString(b.Ingress) || !advisoryDigest.MatchString(b.PolicyHash) || !advisoryDigest.MatchString(b.CalibrationHash) {
			return fmt.Errorf("invalid infershift service binding %q", ref)
		}
	}
	source := forecastSource{tenant, client, maps.Clone(cfg.Services)}
	i.forecast = &tools.Func{Desc: tools.Descriptor{Name: "inference.capacity_forecast", Version: "1.0.0-rc.8", Risk: domain.RiskR0, Trust: "T3", Source: "native", TargetArg: "service",
		Description: "Read an existing InferShift Shadow forecast for one bound pool, traffic class and ingress. For investigation only. Cannot authorize dispatch or establish actual capacity.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"service":{"type":"string"},"request_id":{"type":"string","pattern":"^[a-z0-9][a-z0-9-]{0,62}$"}},"required":["service","request_id"],"additionalProperties":false}`)}, Fn: source.read}
	return nil
}

type forecastDecision struct {
	RequestID, Scope, Policy, Calibration, Proof, Snapshot, Mode, Verdict, AtomicDigest string
	ValidUntil                                                                          time.Time
	Steps                                                                               []struct {
		OffsetSec, HoldSec *int
		Limits             []struct {
			Pool, TrafficClass, Ingress, Bottleneck string
			IncrementRPS                            *int64
		}
	}
}

type forecastStep struct {
	Offset     int    `json:"offset_seconds"`
	Hold       int    `json:"hold_seconds"`
	Increment  int64  `json:"increment_rps"`
	Bottleneck string `json:"bottleneck"`
}

func (f forecastSource) read(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
	var a struct {
		Service   string
		RequestID string `json:"request_id"`
	}
	if err := advisoryArgs(ctx, f.tenant, args, &a); err != nil {
		return nil, err
	}
	b, ok := f.bindings[a.Service]
	if !ok || !advisoryID.MatchString(a.RequestID) {
		return nil, fmt.Errorf("%w: unknown InferShift binding", domain.ErrNotDispatched)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var d forecastDecision
	date, err := advisoryGet(ctx, f.client, "/v1/decisions/"+a.RequestID, nil, &d)
	if err != nil {
		return nil, err
	}
	if d.RequestID != a.RequestID || d.Scope != b.Scope || d.Policy != b.PolicyHash || d.Calibration != b.CalibrationHash || d.Mode != "Shadow" || d.AtomicDigest != "" ||
		!advisoryDigest.MatchString(d.Proof) || !advisoryDigest.MatchString(d.Snapshot) || !d.ValidUntil.After(date) || !d.ValidUntil.After(time.Now()) ||
		!slices.Contains([]string{"CANDIDATE", "BLOCKED", "UNKNOWN"}, d.Verdict) || d.Steps == nil || len(d.Steps) > 32 || (d.Verdict == "CANDIDATE") != (len(d.Steps) > 0) {
		return nil, errAdvisoryEvidence
	}
	steps := make([]forecastStep, 0, len(d.Steps))
	for _, step := range d.Steps {
		if step.OffsetSec == nil || *step.OffsetSec < 0 || *step.OffsetSec > 3600 || step.HoldSec == nil || *step.HoldSec < 1 || *step.HoldSec > 3600 || len(step.Limits) > 256 {
			return nil, errAdvisoryEvidence
		}
		matches := 0
		for _, limit := range step.Limits {
			if limit.Pool != b.Pool || limit.TrafficClass != b.TrafficClass || limit.Ingress != b.Ingress {
				continue
			}
			if limit.IncrementRPS == nil || *limit.IncrementRPS < 0 || *limit.IncrementRPS > 1<<53-1 || !slices.Contains([]string{"PREFILL", "DECODE", "KV", "LINK", "POLICY", "JOINT"}, limit.Bottleneck) {
				return nil, errAdvisoryEvidence
			}
			matches++
			steps = append(steps, forecastStep{*step.OffsetSec, *step.HoldSec, *limit.IncrementRPS, limit.Bottleneck})
		}
		if matches != 1 {
			return nil, errAdvisoryEvidence
		}
	}
	return json.Marshal(struct {
		Advisory   bool           `json:"advisory_only"`
		Verdict    string         `json:"verdict"`
		ValidUntil time.Time      `json:"valid_until"`
		Snapshot   string         `json:"snapshot"`
		Proof      string         `json:"proof"`
		Steps      []forecastStep `json:"steps"`
	}{true, d.Verdict, d.ValidUntil, d.Snapshot, d.Proof, steps})
}
