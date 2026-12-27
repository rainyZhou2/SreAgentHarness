package lifecyclehttp

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workengine"
)

type Endpoint struct {
	URL       string `json:"url"`
	CAFile    string `json:"ca_file,omitempty"`
	TokenFile string `json:"token_file"`
}

func (e Endpoint) Validate() error {
	u, err := url.Parse(e.URL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Path != "" || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || strings.TrimSpace(e.TokenFile) == "" {
		return errors.New("lifecycle requires an HTTPS origin and token file")
	}
	return nil
}

type Client struct {
	endpoint Endpoint
	http     *http.Client
}

func New(e Endpoint) (*Client, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if e.CAFile != "" {
		data, err := os.ReadFile(e.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read lifecycle CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(data) {
			return nil, errors.New("invalid lifecycle CA")
		}
		tlsConfig.RootCAs = pool
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = tlsConfig
	tr.Proxy = nil
	tr.MaxConnsPerHost = 32
	tr.MaxIdleConnsPerHost = 8
	return &Client{endpoint: e, http: &http.Client{Transport: tr, Timeout: 60 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *Client) Close() { c.http.CloseIdleConnections() }

func (c *Client) post(ctx context.Context, path, key string, request, response any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	raw, err := json.Marshal(request)
	if err != nil || len(raw) > 1<<20 || key == "" {
		return errors.New("invalid lifecycle request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint.URL+"/v1/"+path, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("lifecycle request: %w", err)
	}
	token, err := os.ReadFile(c.endpoint.TokenFile)
	if err != nil || len(token) > 8192 || len(bytes.TrimSpace(token)) == 0 {
		return errors.New("invalid lifecycle credential")
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	res, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return orchestration.ErrLifecycleTransient
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusAccepted:
		return orchestration.ErrLifecyclePending
	case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return orchestration.ErrLifecycleTransient
	case http.StatusOK:
	default:
		return fmt.Errorf("lifecycle %s returned HTTP %d", path, res.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20+1))
	if err != nil {
		return orchestration.ErrLifecycleTransient
	}
	var reply struct {
		Key    string          `json:"idempotency_key"`
		Result json.RawMessage `json:"result"`
	}
	if domain.CheckDecisionJSON(b) != nil || json.Unmarshal(b, &reply) != nil || reply.Key != key || len(reply.Result) == 0 || reply.Result[0] != '{' || json.Unmarshal(reply.Result, response) != nil {
		return errors.New("invalid or unrelated lifecycle receipt")
	}
	return nil
}

func (c *Client) Observe(ctx context.Context, r orchestration.LifecycleRequest) (out orchestration.BreachMeasurement, err error) {
	err = c.post(ctx, "breach", r.IdempotencyKey, r, &out)
	return
}

func (c *Client) Measure(ctx context.Context, r orchestration.LifecycleRequest, t orchestration.TrialRequest) (out orchestration.TrialMeasurement, err error) {
	body := struct {
		orchestration.LifecycleRequest
		Trial orchestration.TrialRequest `json:"trial"`
	}{r, t}
	err = c.post(ctx, "measure", r.IdempotencyKey, body, &out)
	return
}

func (c *Client) Replay(ctx context.Context, r orchestration.LifecycleRequest) (out orchestration.FailbackSample, err error) {
	err = c.post(ctx, "replay", r.IdempotencyKey, r, &out)
	return
}

type reviewRequest struct {
	Tenant     string           `json:"tenant"`
	WorkID     string           `json:"work_id"`
	ActionID   string           `json:"action_id"`
	IntentHash string           `json:"intent_hash"`
	Stage      string           `json:"stage"`
	Target     string           `json:"target"`
	TargetUID  string           `json:"target_uid"`
	Version    string           `json:"version"`
	Diff       action.FieldDiff `json:"diff"`
}

func (c *Client) Review(ctx context.Context, w work.Work, a action.Record) (out workengine.ReviewEvidence, err error) {
	if a.WorkID != w.ID || a.TenantID != w.TenantID || a.Preflight == nil || a.Preflight.Preview == nil || len(a.Preflight.Preview.Diffs) != 1 {
		return out, workengine.ErrReviewScope
	}
	req := reviewRequest{w.TenantID, w.ID, a.ID, a.IntentHash, a.StageID, a.TargetRef, a.TargetUID, a.TargetVersion, a.Preflight.Preview.Diffs[0]}
	key := cpkit.MustHash([]string{"review.v1", w.TenantID, w.ID, a.ID, a.IntentHash, fmt.Sprint(a.Version)})
	err = c.post(ctx, "review", key, req, &out)
	return
}
