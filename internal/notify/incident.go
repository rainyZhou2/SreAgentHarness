package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"go-sre-harness/internal/netguard"
)

// IncidentRelay posts only approved text to an operator-configured, idempotent endpoint.
type IncidentRelay struct{ client *http.Client }

func ValidateRelay(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" || u.ForceQuery || len(raw) > 2048 || (netguard.NetPolicy{}).CheckHost(u) != nil {
		return errors.New("incident relay requires a permitted HTTPS URL without credentials, query or fragment")
	}
	return nil
}

func NewIncidentRelay() *IncidentRelay {
	c := (netguard.NetPolicy{}).Client(5 * time.Second)
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &IncidentRelay{client: c}
}

func (r *IncidentRelay) Close() { r.client.CloseIdleConnections() }

func (r *IncidentRelay) Send(ctx context.Context, endpoint, id, body string) string {
	data, err := json.Marshal(struct {
		Message string `json:"message"`
	}{body})
	if err != nil || id == "" || body == "" {
		return "failed"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(data))
	if err != nil {
		return "failed"
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", id)
	resp, err := r.client.Do(req)
	if err != nil {
		if errors.Is(err, netguard.ErrBlocked) {
			return "failed"
		}
		return "retry"
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return "delivered"
	case resp.StatusCode == 408 || resp.StatusCode == 429 || resp.StatusCode >= 500:
		return "retry"
	default:
		return "failed"
	}
}
