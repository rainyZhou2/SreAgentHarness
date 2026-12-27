//go:build inference_acceptance

package sre

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"testing"
	"time"
)

func TestReadOnlyServingEnvironment(t *testing.T) {
	path := os.Getenv("HARNESS_INFERENCE_ACCEPTANCE_CONFIG")
	if path == "" {
		t.Fatal("explicit SRE configuration required")
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var cfg Config
	dec := json.NewDecoder(file)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		t.Fatal(err)
	}
	if dec.Decode(new(any)) != io.EOF {
		t.Fatal("trailing configuration data")
	}
	if cfg.AIInfra == nil || cfg.Kubernetes == nil {
		t.Fatal("ai_infra and kubernetes are required")
	}
	dry := true
	cfg.Kubernetes.DryRun = &dry
	caps, err := Capabilities(Config{Kubernetes: cfg.Kubernetes, AIInfra: cfg.AIInfra, Traffic: cfg.Traffic})
	if err != nil {
		t.Fatal(err)
	}
	var i *inference
	for _, c := range caps {
		if inf, ok := c.(*inference); ok {
			i = inf
		}
	}
	if i == nil || len(i.order) == 0 {
		t.Fatal("configure inference services")
	}
	reportPath := os.Getenv("HARNESS_INFERENCE_REPORT")
	samples := 1
	if reportPath != "" {
		samples = 3
	}
	var results []servingAssessment
	for _, ref := range i.order {
		s := i.byRef[ref]
		t.Run(s.Engine+"/"+ref, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			for j := 0; j < samples; j++ {
				if j > 0 {
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-time.After(15 * time.Second):
					}
				}
				a, err := i.assessServing(ctx, s)
				if err != nil {
					t.Fatal(err)
				}
				if a.IngressMode != "" {
					t.Logf("sample %d, ingress %s window %s, objectives %v", j+1, a.IngressMode, a.IngressWindow, a.IngressObjectives)
				}
				results = append(results, a)
				t.Logf("sample %d, latency within target %v, pool forecasts %+v", j+1, a.WithinLatencySLO, a.Forecasts)
			}
			if i.routes != nil {
				for target, f := range i.routes.cfg.Failover {
					if f.Service == ref {
						if opt := i.routes.shiftOption(ctx, target, f); opt.Blocked != "" {
							t.Fatal(opt.Blocked)
						}
					}
				}
			}
		})
	}

	if reportPath != "" && !t.Failed() {
		output, err := os.OpenFile(reportPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.NewEncoder(output).Encode(results); err != nil {
			output.Close()
			t.Fatal(err)
		}
		if err := output.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
