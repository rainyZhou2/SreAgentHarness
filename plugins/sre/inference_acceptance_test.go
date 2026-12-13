//go:build inference_acceptance

package sre

import (
	"context"
	"encoding/json"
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
	if i == nil {
		t.Fatal("configure inference services")
	}
	for _, ref := range i.order {
		s := i.byRef[ref]
		t.Run(s.Engine+"/"+ref, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			snap, err := i.snapshot(ctx, s)
			if err != nil || snap.TTFTp95 == nil || *snap.TTFTp95 <= 0 || snap.GenTokens == nil || *snap.GenTokens <= 0 {
				t.Fatalf("active latency and token observations required: %v", err)
			}
			if s.Prefill == nil && s.Decode == nil {
				t.Fatal("configure at least one pool")
			}
			for name, pool := range map[string]*ServingPool{"prefill": s.Prefill, "decode": s.Decode} {
				if pool == nil {
					continue
				}
				expr, err := s.expr(name + "_queue")
				if err != nil {
					t.Fatal(err)
				}
				if q, ok, err := i.p.scalar(ctx, expr); err != nil || !ok || q < 0 {
					t.Fatalf("%s queue unavailable: %v", name, err)
				}
				opt := i.scaleOption(ctx, s, pool, name, snap)
				if opt.Blocked != "" || opt.ExtraGPUs <= 0 {
					t.Fatalf("%s scale-out preflight: %s", name, opt.Blocked)
				}
				t.Logf("%s preflight target %d, additional GPUs %d", name, opt.Replicas, opt.ExtraGPUs)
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
}
