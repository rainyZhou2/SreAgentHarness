package sre

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"
)

// DiagnosticSignal is a service-scoped nonnegative gauge or recording rule.
// The configured maximum uses the rule's units. Zero permits no positive values.
type DiagnosticSignal struct {
	Layer  string  `json:"layer"`
	Metric string  `json:"metric"`
	Max    float64 `json:"max"`
}

func validateSignals(signals []DiagnosticSignal) error {
	if len(signals) > 8 {
		return fmt.Errorf("diagnostic_signals exceeds 8 entries")
	}
	seen := map[string]bool{}
	for n, signal := range signals {
		switch signal.Layer {
		case "gpu", "nccl", "network", "storage":
		default:
			return fmt.Errorf("diagnostic_signals[%d].layer must be gpu, nccl, network or storage", n)
		}
		if !metricNameRe.MatchString(signal.Metric) || seen[signal.Metric] {
			return fmt.Errorf("diagnostic_signals[%d].metric must be a unique metric name", n)
		}
		if !(signal.Max >= 0) || math.IsInf(signal.Max, 0) {
			return fmt.Errorf("diagnostic_signals[%d].max must be finite and nonnegative", n)
		}
		seen[signal.Metric] = true
	}
	return nil
}

type layerReading struct {
	Metric string   `json:"metric"`
	Max    float64  `json:"max"`
	Value  *float64 `json:"value,omitempty"`
	Reason string   `json:"reason,omitempty"`
}

type layerEvidence struct {
	Supporting    []layerReading `json:"supporting,omitempty"`
	Contradicting []layerReading `json:"contradicting,omitempty"`
	Unknown       []layerReading `json:"unknown,omitempty"`
	NextCheck     string         `json:"next_check"`
}

func (i *inference) readLayers(ctx context.Context, s InferenceService, at time.Time) (map[string]*layerEvidence, string) {
	if len(s.DiagnosticSignals) == 0 {
		return nil, ""
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	layers := map[string]*layerEvidence{
		"gpu":     {NextCheck: "Match the affected pod, GPU UUID and XID onset with new ECC or throttling events."},
		"nccl":    {NextCheck: "Compare collective duration and progress across ranks, then inspect the slowest peer."},
		"network": {NextCheck: "Compare drops, retransmits and RDMA errors on the affected ranks and healthy peers."},
		"storage": {NextCheck: "Align model or KV reads with volume latency and queue depth on the same workers."},
	}
	var blockers []string
	for _, signal := range s.DiagnosticSignals {
		layer := layers[signal.Layer]
		r := layerReading{Metric: signal.Metric, Max: signal.Max}
		reading, cancelRead := context.WithTimeout(ctx, time.Second)
		value, err := i.p.checkedScalar(reading, inferenceGauge("max", signal.Metric, s.Selector), at)
		if err != nil || value < 0 {
			r.Reason = "missing, stale, partial or invalid measurement"
			if reading.Err() != nil {
				r.Reason = "diagnostic read timed out or canceled"
			}
			layer.Unknown = append(layer.Unknown, r)
			blockers = append(blockers, signal.Layer+"/"+signal.Metric+" unknown")
		} else {
			r.Value = &value
			if value > signal.Max {
				layer.Supporting = append(layer.Supporting, r)
				blockers = append(blockers, signal.Layer+"/"+signal.Metric+" above limit")
			} else {
				layer.Contradicting = append(layer.Contradicting, r)
			}
		}
		cancelRead()
	}
	for _, layer := range layers {
		if len(layer.Supporting)+len(layer.Contradicting)+len(layer.Unknown) == 0 {
			layer.Unknown = []layerReading{{Reason: "no service signal configured"}}
		}
	}
	return layers, strings.Join(blockers, ", ")
}

func (i *inference) correlate(ctx context.Context, s InferenceService, at time.Time, d *Diagnosis) {
	d.Layers, d.ScaleBlocked = i.readLayers(ctx, s, at)
	if d.Layers != nil {
		d.Evidence = append(d.Evidence, "Layer readings at "+at.Format(time.RFC3339)+" are correlations. Check identities and timing before assigning cause.")
	}
	if d.Cause == "gpu_fault" {
		// A pod prefix is only a lookup hint. It does not prove workload ownership
		// or that a gauge reporting the last XID describes the current incident.
		d.Cause = ""
		if d.ScaleBlocked != "" {
			d.ScaleBlocked += ", "
		}
		d.ScaleBlocked += "unconfirmed DCGM XID on a candidate pod"
		d.Suggested = "verify pod ownership, GPU UUID and XID onset against the affected request window"
	} else if d.ScaleBlocked != "" {
		d.Cause = ""
		d.Suggested = "check missing or abnormal layer signals against affected workers and a healthy control before adding capacity"
		if len(d.Layers["nccl"].Supporting) > 0 && len(d.Layers["network"].Supporting) > 0 {
			d.Suggested = "compare NCCL straggler ranks with network errors on their peer paths before adding capacity"
		}
	}
}
