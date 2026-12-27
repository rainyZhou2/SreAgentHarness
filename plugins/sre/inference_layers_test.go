package sre

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"go-sre-harness/internal/capability"
)

func layerService(t *testing.T, signals string) InferenceService {
	t.Helper()
	var s InferenceService
	if err := json.Unmarshal([]byte(`{"ref":"service://prod/chat","engine":"sglang","selector":"model=\"chat\"","ttft_slo_seconds":0.4,"queue_limit":10,"diagnostic_signals":`+signals+`}`), &s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestInferenceLayerConfig(t *testing.T) {
	signal := `{"layer":"gpu","metric":"gpu_ecc","max":0}`
	for _, signals := range []string{
		`[{"layer":"unknown","metric":"metric"}]`,
		`[{"layer":"gpu","metric":"sum(secret)"}]`,
		`[{"layer":"storage","metric":"lag","max":-1}]`,
		`[` + signal + `,` + signal + `]`,
		`[` + strings.Repeat(signal+",", 8) + signal + `]`,
	} {
		_, err := newAIInfra(AIInfraConfig{Inference: []InferenceService{layerService(t, signals)}, Prometheus: capability.HTTPConfig{URL: "http://prom.test"}}, nil)
		if err == nil {
			t.Errorf("accepted invalid signals %s", signals)
		}
	}
}

func TestInferenceLayerEvidence(t *testing.T) {
	s := layerService(t, `[
	    {"layer":"gpu","metric":"gpu_ecc","max":0},
	    {"layer":"nccl","metric":"nccl_stall","max":0.2},
	    {"layer":"network","metric":"net_loss","max":0.01},
	    {"layer":"network","metric":"net_drops","max":1},
	    {"layer":"storage","metric":"storage_seconds","max":0.1}
	]`)
	for _, fault := range []string{"mixed", "healthy", "missing", "stale", "partial", "invalid", "unavailable", "xid-hint"} {
		t.Run(fault, func(t *testing.T) {
			at := ""
			reads := 0
			inf := inferenceWithTransport(t, s, func(r *http.Request) (*http.Response, error) {
				q := r.URL.Query().Get("query")
				ts := r.URL.Query().Get("time")
				if r.Method != "GET" || ts == "" || at != "" && ts != at {
					t.Fatal("expected a single read-only evaluation instant")
				}
				at = ts
				v := "0.01"
				warnings := ""
				if strings.HasPrefix(q, "DCGM") {
					if fault == "xid-hint" && strings.Contains(q, "XID") {
						return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"Hostname":"n1","gpu":"0","namespace":"prod","pod":"chat-other-1"},"value":[%s,"79"]}]}}`, ts))
					}
					return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
				}
				if strings.Contains(q, "num_queue_reqs") {
					v = "20"
				}
				if strings.Contains(q, "time_to_first_token") {
					v = "1"
				}
				for _, metric := range []string{"gpu_ecc", "nccl_stall", "net_loss", "net_drops", "storage_seconds"} {
					if !strings.Contains(q, metric+"{") {
						continue
					}
					reads++
					if !strings.Contains(q, metric+"{"+s.Selector+"}") || !strings.Contains(q, "min(timestamp(") || !strings.Contains(q, "max(timestamp(") {
						t.Fatal("unscoped or stale telemetry", q)
					}
					v = "0"
					if fault == "mixed" && (metric == "nccl_stall" || metric == "net_loss") {
						v = "0.25"
					}
					if metric == "storage_seconds" {
						switch fault {
						case "missing":
							return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
						case "partial":
							warnings = `"warnings":["incomplete"],`
						case "stale":
							n, _ := strconv.ParseInt(ts, 10, 64)
							ts = fmt.Sprint(n - 99)
						case "invalid":
							v = "-2"
						case "unavailable":
							return kubeResponse(503, "secret upstream response")
						}
					}
				}
				return kubeResponse(200, fmt.Sprintf(`{"status":"success",%s"data":{"resultType":"vector","result":[{"value":[%s,"%s"]}]}}`, warnings, ts, v))
			})
			data, err := inf.toolDiagnose(t.Context(), "", json.RawMessage(`{"service":"service://prod/chat"}`))
			if err != nil {
				t.Fatal(err)
			}
			var res struct {
				Diagnosis struct {
					Cause     string
					Suggested string `json:"suggested_action"`
					Blocked   string `json:"scale_blocked"`
					Layers    map[string]struct{ Supporting, Contradicting, Unknown []json.RawMessage }
				}
			}
			if json.Unmarshal(data, &res) != nil || reads != 5 || len(res.Diagnosis.Layers) != 4 || strings.Contains(string(data), "secret upstream") {
				t.Fatal(string(data), reads)
			}
			d := res.Diagnosis
			if fault == "healthy" {
				if d.Cause != "capacity" || d.Blocked != "" || !strings.Contains(d.Suggested, "scale") {
					t.Fatal(string(data))
				}
			} else if d.Blocked == "" || d.Cause == "gpu_fault" || strings.Contains(d.Suggested, "deployment.scale") || strings.Contains(d.Suggested, "node.cordon") {
				t.Fatal(string(data))
			}
			switch fault {
			case "mixed":
				if len(d.Layers["nccl"].Supporting) != 1 || len(d.Layers["network"].Supporting) != 1 || len(d.Layers["network"].Contradicting) != 1 || len(d.Layers["gpu"].Contradicting) != 1 || !strings.Contains(d.Suggested, "NCCL") {
					t.Fatal(string(data))
				}
			case "healthy", "xid-hint":
			default:
				if len(d.Layers["storage"].Unknown) != 1 {
					t.Fatal(string(data))
				}
			}
		})
	}
}

func TestInferenceLayerCancellation(t *testing.T) {
	s := layerService(t, `[{"layer":"gpu","metric":"gpu_ecc"}]`)
	c, cancel := context.WithCancel(t.Context())
	defer cancel()
	i := inferenceWithTransport(t, s, func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Query().Get("query"), "gpu_ecc") {
			cancel()
			return nil, context.Canceled
		}
		return kubeResponse(200, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
	})
	if _, err := i.toolDiagnose(c, "", json.RawMessage(`{"service":"service://prod/chat"}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("lost cancellation: %v", err)
	}
}

func TestInferenceLayerInstructionsAndUnconfirmedCapacity(t *testing.T) {
	for _, tpl := range (&inference{}).WorkTemplates() {
		for _, stage := range tpl.Stages {
			if stage.ID != "investigate" {
				continue
			}
			for _, key := range []string{"NCCL", "network", "storage", "scale_blocked"} {
				if !strings.Contains(stage.Run.Goal, key) {
					t.Errorf("%s missing %s", tpl.ID, key)
				}
			}
		}
	}
	s := layerService(t, `[{"layer":"network","metric":"drops"}]`)
	s.Decode = &ServingPool{Ref: "deployment://prod/worker"}
	s.TPOTSLO = .05
	d := diagnose(s, snapshot{TPOTp95: f64(.1), DecodeQueue: f64(0)}, nil)
	if strings.Contains(d.Suggested, "scale") || d.Cause == "decode_backpressure" {
		t.Fatalf("TPOT alone suggested capacity %+v", d)
	}
	s.StreamBreakSLO = .02
	d = diagnose(s, snapshot{StreamBreakRatio: f64(.04), Queue: f64(0), KVCache: f64(.1)}, nil)
	if d.Cause != "stream_interruption" || strings.Contains(d.Suggested, "scale") {
		t.Fatalf("stream diagnosis %+v", d)
	}
}

func TestInferenceLayerCollectorDefersCapacityAdvice(t *testing.T) {
	s := layerService(t, `[{"layer":"storage","metric":"kv_read_seconds","max":0.2}]`)
	i := inferenceWithTransport(t, s, func(r *http.Request) (*http.Response, error) {
		q := r.URL.Query().Get("query")
		if strings.Contains(q, "kv_read_seconds") {
			t.Fatal("collector should defer optional reads to the investigation")
		}
		v := "0.25"
		switch {
		case strings.Contains(q, "time_to_first_token"):
			v = "1"
		case strings.Contains(q, "num_queue_reqs"):
			v = "20"
		}
		return kubeResponse(200, fmt.Sprintf(`{"status":"success","data":{"resultType":"vector","result":[{"value":[1,"%s"]}]}}`, v))
	})
	o, err := i.collect(t.Context(), time.Unix(1800000000, 0))
	if err != nil || len(o.Events) != 1 {
		t.Fatalf("expected one incident, %v %v", o.Events, err)
	}
	var payload struct{ Diagnosis Diagnosis }
	if err := json.Unmarshal(o.Events[0].Payload, &payload); err != nil || !strings.Contains(payload.Diagnosis.Suggested, "inference.diagnose") || strings.Contains(payload.Diagnosis.Suggested, "deployment.scale") {
		t.Fatalf("unverified scaling suggestion: %+v", payload)
	}
}
