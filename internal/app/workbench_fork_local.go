package app

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/gateway"
	"go-sre-harness/internal/gateway/openai"
	"go-sre-harness/internal/workbench"
	"go-sre-harness/internal/workbench/modelrunner"
)

type forkTransport struct{ *http.Transport }

func (t forkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	response, err := t.Transport.RoundTrip(req)
	if err == nil {
		response.Body = http.MaxBytesReader(nil, response.Body, 128<<10)
	}
	return response, err
}

func localForkGateway(model, endpoint, socket string) (*gateway.Gateway, func(), error) {
	dialer := net.Dialer{Timeout: 5 * time.Second}
	transport := &http.Transport{DialContext: dialer.DialContext, MaxResponseHeaderBytes: 16384, DisableKeepAlives: true, DisableCompression: true}
	if socket != "" {
		var err error
		transport, err = modelrunner.Transport(socket)
		if err != nil {
			return nil, nil, err
		}
		endpoint = modelrunner.BaseURL + "/chat/completions"
	} else {
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != "http" || u.User != nil ||
			(u.Hostname() != "127.0.0.1" && u.Hostname() != "::1") ||
			(u.Path != "/v1/chat/completions" && u.Path != "/engines/v1/chat/completions") ||
			endpoint != "http://"+net.JoinHostPort(u.Hostname(), u.Port())+u.Path {
			return nil, nil, errors.New("expected an HTTP loopback IP, explicit port and local chat completions path")
		}
		port, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port == 0 {
			return nil, nil, errors.New("invalid loopback port")
		}
	}
	client := &http.Client{Transport: forkTransport{transport}, Timeout: workbench.ForkTimeout}
	provider := openai.New(openai.Config{BaseURL: strings.TrimSuffix(endpoint, "/chat/completions"), JSONDecision: true, HTTPClient: client})
	ep := gateway.OpenAICompatibleEndpoint(model, 16384, workbench.ForkMaxOutput)
	ep.Capabilities.Tools = false
	policy := gateway.RoutePolicy{ID: "local-fork", Version: 1, MaxAttempts: 1, Aliases: map[string][]string{model: {ep.ID}}, Endpoints: []gateway.Endpoint{ep}}
	gw := gateway.New(policy, gateway.NewMemLedger(), gateway.NewMemArtifacts(), gateway.Admission{MaxInflightPerTenant: 1}, slog.New(slog.DiscardHandler), provider)
	return gw, client.CloseIdleConnections, nil
}

type forkDirectory struct {
	path string
	root *os.Root
}

func (j *forkDirectory) Begin(r workbench.ForkReport) error {
	if err := os.Mkdir(j.path, 0700); err != nil {
		return errors.New("fork ledger requires a new private directory")
	}
	root, err := os.OpenRoot(j.path)
	if err != nil {
		return errors.New("cannot open fork ledger")
	}
	j.root = root
	return j.append("request.json", r)
}

func (j *forkDirectory) Finish(r workbench.ForkReport) error {
	return j.append("result.json", r)
}

func (j *forkDirectory) append(name string, report workbench.ForkReport) error {
	f, err := j.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return errors.New("cannot create fork ledger entry")
	}
	err = json.NewEncoder(f).Encode(report)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return errors.New("cannot persist fork ledger entry")
	}
	dir, err := j.root.Open(".")
	if err != nil {
		return errors.New("cannot open fork ledger directory")
	}
	if errors.Join(dir.Sync(), dir.Close()) != nil {
		return errors.New("cannot sync fork ledger")
	}
	return nil
}

func reviewFork(ctx context.Context, report *workbench.ForkReport, model, endpoint, socket, dir string) error {
	target := workbench.ForkModel{Model: model}
	if socket != "" {
		digest, err := modelrunner.Resolve(ctx, socket, model)
		if err != nil {
			return err
		}
		target.Digest = digest
	}
	gw, closeGateway, err := localForkGateway(target.ID(), endpoint, socket)
	if err != nil {
		return err
	}
	defer closeGateway()
	journal := &forkDirectory{path: dir}
	err = report.Review(ctx, target, gw, journal)
	if journal.root != nil {
		err = errors.Join(err, journal.root.Close())
	}
	return err
}
