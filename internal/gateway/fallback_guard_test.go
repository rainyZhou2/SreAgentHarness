package gateway

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
)

type endpointRoutedProvider struct {
	failEndpoints map[string]bool
	called        []string
}

func (p *endpointRoutedProvider) ID() string { return "routed" }

func (p *endpointRoutedProvider) Stream(_ context.Context, ep Endpoint, _ Request, emit Sink) error {
	p.called = append(p.called, ep.ID)
	if p.failEndpoints[ep.ID] {
		return &Error{Code: ErrProviderUnavailable, Delivery: NotSent, Sent: false, Msg: ep.ID + " down"}
	}
	emit(Event{Type: EvStarted})
	emit(Event{Type: EvTextDelta, Text: "ok from " + ep.ID})
	u := Usage{InputTokens: 50, OutputTokens: 20}
	emit(Event{Type: EvCompleted, FinishReason: "end_turn", Usage: &u})
	return nil
}

func TestFallbackUnauthorizedForDataClassRefusesEgressAndRequiresHumanHandoff(t *testing.T) {
	quietLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	policy := RoutePolicy{
		ID:          "multi-tenant-guard",
		Version:     1,
		MaxAttempts: 2,
		Aliases: map[string][]string{
			"reasoner": {"private-t1", "private-t2", "public-cloud-fallback"},
		},
		Endpoints: []Endpoint{
			{
				ID:            "private-t1",
				ProviderID:    "routed",
				Pricing:       Pricing{Version: "v1", InputPerMTok: 1, OutputPerMTok: 2},
				ModelID:       "vllm-sre-70b",
				Tenants:       []string{"tenant-a"},
				MaxDataClass:  "confidential",
				Priority:      1,
				ContextWindow: 32000,
				MaxOutput:     2000,
			},
			{
				ID:            "private-t2",
				ProviderID:    "routed",
				Pricing:       Pricing{Version: "v1", InputPerMTok: 1, OutputPerMTok: 2},
				ModelID:       "vllm-sre-70b",
				Tenants:       []string{"tenant-b"},
				MaxDataClass:  "confidential",
				Priority:      1,
				ContextWindow: 32000,
				MaxOutput:     2000,
			},
			{
				ID:            "public-cloud-fallback",
				ProviderID:    "routed",
				Pricing:       Pricing{Version: "v1", InputPerMTok: 1, OutputPerMTok: 2},
				ModelID:       "cloud-backup",
				MaxDataClass:  "internal",
				Priority:      2,
				ContextWindow: 32000,
				MaxOutput:     2000,
			},
		},
	}

	prov := &endpointRoutedProvider{failEndpoints: map[string]bool{"private-t1": true}}
	gw := New(policy, NewMemLedger(), &securityArtifactProbe{}, Admission{
		MaxInflightPerTenant: 2,
		TenantBudgetMicros:   map[string]int64{"tenant-a": 100_000, "tenant-b": 100_000},
	}, quietLog, prov)

	// 1. tenant-a's primary private model fails, and its Work carries "confidential" data.
	//    public-cloud-fallback only permits "internal" data, so egress MUST NOT fall back to it
	//    and must surface ErrDataClassDenied (human handoff required).
	_, err := gw.Generate(context.Background(), Scope{
		TenantID:  "tenant-a",
		RunID:     "run-a-1",
		WorkID:    "work-a-1",
		DataClass: "confidential",
	}, Request{ModelAlias: "reasoner", MaxOutputTokens: 256}, nil)
	ge, ok := AsError(err)
	if !ok || ge.Code != ErrDataClassDenied || !ge.RequiresHumanHandoff() {
		t.Fatalf("expected ErrDataClassDenied requiring human handoff, got %v (ge=%+v)", err, ge)
	}
	if !strings.Contains(ge.Msg, "public-cloud-fallback") {
		t.Fatalf("expected blocked fallback endpoint named in reason: %q", ge.Msg)
	}
	for _, calledID := range prov.called {
		if calledID == "public-cloud-fallback" || calledID == "private-t2" {
			t.Fatalf("confidential tenant-a request leaked to %s (calls=%v)", calledID, prov.called)
		}
	}

	// 2. When tenant-a sends non-confidential ("internal") data, fallback to public-cloud-fallback IS permitted.
	respInternal, err := gw.Generate(context.Background(), Scope{
		TenantID:  "tenant-a",
		RunID:     "run-a-2",
		WorkID:    "work-a-2",
		DataClass: "internal",
	}, Request{ModelAlias: "reasoner", MaxOutputTokens: 256}, nil)
	if err != nil || respInternal.EndpointID != "public-cloud-fallback" {
		t.Fatalf("expected compliant internal request to fall back cleanly, got resp=%+v err=%v", respInternal, err)
	}

	// 3. Meanwhile tenant-b's urgent confidential incident continues unaffected on private-t2.
	respTenantB, err := gw.Generate(context.Background(), Scope{
		TenantID:  "tenant-b",
		RunID:     "run-b-1",
		WorkID:    "work-b-1",
		DataClass: "confidential",
		Priority:  100,
	}, Request{ModelAlias: "reasoner", MaxOutputTokens: 256}, nil)
	if err != nil || respTenantB.EndpointID != "private-t2" {
		t.Fatalf("expected tenant-b confidential request to succeed on private-t2, got resp=%+v err=%v", respTenantB, err)
	}
}
