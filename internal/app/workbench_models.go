package app

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"time"

	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/gateway/openai"
	"go-sre-harness/internal/workbench"
)

func liveComparison(ctx context.Context, runner *workbench.Runner, c workbench.Case, variants []workbench.Variant, path string, getenv func(string) string) (workbench.Experiment, error) {
	d, err := workbench.LoadDecision(path)
	if err != nil {
		return workbench.Experiment{}, err
	}
	gen, closeClient, err := benchGateway(variants, getenv)
	if err != nil {
		return workbench.Experiment{}, err
	}
	defer closeClient()
	return runner.CompareLive(ctx, c, variants, d, gen)
}

func benchGateway(variants []workbench.Variant, getenv func(string) string) (*gateway.Gateway, func(), error) {
	base, key, socket := getenv("HARNESS_BENCH_MODEL_URL"), getenv("HARNESS_BENCH_MODEL_KEY"), getenv("HARNESS_BENCH_MODEL_SOCKET")
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, nil, fmt.Errorf("HARNESS_BENCH_MODEL_URL must specify a model base URL without credentials")
	}
	local := u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()
	if u.Scheme != "https" && !(u.Scheme == "http" && local) {
		return nil, nil, fmt.Errorf("model endpoint requires HTTPS or loopback HTTP")
	}
	dialer := net.Dialer{Timeout: 10 * time.Second}
	transport := &http.Transport{DialContext: dialer.DialContext, TLSHandshakeTimeout: 10 * time.Second, MaxResponseHeaderBytes: 32768}
	if socket != "" {
		if !local || !filepath.IsAbs(socket) {
			return nil, nil, fmt.Errorf("model socket requires an absolute path and loopback URL")
		}
		transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		}
	}
	client := &http.Client{Transport: transport, Timeout: 90 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	provider := openai.New(openai.Config{JSONDecision: true, BaseURL: base, APIKey: key, HTTPClient: client})
	policy := gateway.RoutePolicy{ID: "bench", Version: 1, MaxAttempts: 1, Aliases: map[string][]string{}}
	for _, v := range variants {
		if _, ok := policy.Aliases[v.Model]; ok {
			continue
		}
		ep := gateway.OpenAICompatibleEndpoint(v.Model, 16384, 384)
		ep.ID = fmt.Sprintf("endpoint-%d", len(policy.Endpoints))
		policy.Aliases[v.Model] = []string{ep.ID}
		policy.Endpoints = append(policy.Endpoints, ep)
	}
	gen := gateway.New(policy, gateway.NewMemLedger(), gateway.NewMemArtifacts(), gateway.Admission{}, nil, provider)
	return gen, client.CloseIdleConnections, nil
}
