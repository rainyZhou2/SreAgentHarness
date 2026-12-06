package eventhistory

import (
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
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
)

type Client struct {
	source     string
	endpoint   *url.URL
	config     eventing.HistoryConfig
	http       *http.Client
	authority  string
	cursorBase string
}

func New(source string, config eventing.HistoryConfig) (*Client, error) {
	endpoint, err := url.Parse(config.URL)
	if err != nil || endpoint.Scheme != "https" || endpoint.Host == "" || endpoint.User != nil ||
		endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" {
		return nil, errors.New("event history URL must be HTTPS without credentials, query or fragment")
	}
	if (config.TokenEnv == "") == (config.TokenFile == "") {
		return nil, errors.New("event history requires exactly one of token_env or token_file")
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if config.CAFile != "" {
		data, err := os.ReadFile(config.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read event history CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(data) {
			return nil, errors.New("event history CA contains no certificates")
		}
		tlsConfig.RootCAs = pool
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	h := &http.Client{Transport: transport, Timeout: 15 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	authority := cpkit.MustHash(config)
	return &Client{source: source, endpoint: endpoint, config: config, http: h,
		authority: authority, cursorBase: "history:" + authority + ":"}, nil
}

func (c *Client) Authority() string { return c.authority }

func (c *Client) Reconcile(ctx context.Context, req eventing.SourceReconcileRequest) (eventing.SourceReconcilePage, error) {
	if req.TenantID == "" || req.Source != c.source || req.Limit < 1 || req.Limit > 1000 {
		return eventing.SourceReconcilePage{}, errors.New("invalid event history request scope or limit")
	}
	token, err := c.token()
	if err != nil {
		return eventing.SourceReconcilePage{}, err
	}
	cursor, scoped := strings.CutPrefix(req.Cursor, c.cursorBase)
	if !scoped {
		cursor = ""
	}
	u := *c.endpoint
	u.RawQuery = url.Values{"tenant_id": {req.TenantID}, "source": {req.Source}, "cursor": {cursor}, "limit": {strconv.Itoa(req.Limit)}}.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return eventing.SourceReconcilePage{}, err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", "application/json")
	res, err := c.http.Do(request)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return eventing.SourceReconcilePage{}, fmt.Errorf("event history request: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return eventing.SourceReconcilePage{}, fmt.Errorf("event history returned HTTP %d", res.StatusCode)
	}
	var page struct {
		TenantID string `json:"tenant_id"`
		Source   string `json:"source"`
		eventing.SourceReconcilePage
	}
	const maxBody = 8 << 20
	body, err := io.ReadAll(io.LimitReader(res.Body, maxBody+1))
	if err != nil {
		return eventing.SourceReconcilePage{}, err
	}
	if len(body) > maxBody {
		return eventing.SourceReconcilePage{}, errors.New("event history response exceeds size limit")
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return eventing.SourceReconcilePage{}, fmt.Errorf("decode event history page: %w", err)
	}
	if page.TenantID != req.TenantID || page.Source != req.Source {
		return eventing.SourceReconcilePage{}, errors.New("event history response has a different tenant or source")
	}
	if page.NextCursor != "" {
		page.NextCursor = c.cursorBase + page.NextCursor
	}
	return page.SourceReconcilePage, nil
}

func (c *Client) token() (string, error) {
	var token string
	if c.config.TokenFile != "" {
		data, err := os.ReadFile(c.config.TokenFile)
		if err != nil {
			return "", fmt.Errorf("read event history token: %w", err)
		}
		token = string(data)
	} else {
		token = os.Getenv(c.config.TokenEnv)
	}
	token = strings.TrimSpace(token)
	if token == "" || strings.ContainsAny(token, "\r\n") {
		return "", errors.New("event history token is empty or invalid")
	}
	return token, nil
}
