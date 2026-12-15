package workclient

import (
	"context"
	"net/http"
	"net/url"
	"sort"
	"time"
)

// RunbookItem pairs a stored runbook with its current server-reported problems.
type RunbookItem struct {
	Runbook
	Problems []string `json:"problems,omitempty"`
}

// RunbookFilter queries or recalls operational runbooks.
type RunbookFilter struct {
	Subject     string
	AlertType   string
	Environment string
	Fingerprint string
	Versions    map[string]string
	// RecallOnly enforces reviewed, redacted, active, in-date recall filtering.
	RecallOnly bool
}

// IncidentMetricsResponse is the wire payload of GET /api/incident-metrics.
type IncidentMetricsResponse struct {
	Scope  string         `json:"scope"`
	Report IncidentReport `json:"report"`
	AsOf   time.Time      `json:"as_of"`
}

// ApprovalCard fetches the structured diff, provenance and verification summary
// bound to an action's pinned intent hash.
func (c *Client) ApprovalCard(ctx context.Context, actionID string) (ApprovalCard, error) {
	var card ApprovalCard
	_, err := c.do(ctx, http.MethodGet, "/api/actions/"+esc(actionID)+"/approval-card", nil, nil, &card)
	return card, err
}

// Experience reads the 4-dimension action contribution, hypotheses and review
// status of a root incident Work.
func (c *Client) Experience(ctx context.Context, workID string) (ExperienceDetail, error) {
	var detail ExperienceDetail
	_, err := c.do(ctx, http.MethodGet, "/api/works/"+esc(workID)+"/experience", nil, nil, &detail)
	return detail, err
}

// IncidentMetrics aggregates tenant incident recovery metrics, recommendations
// and invalidated recommendation traces.
func (c *Client) IncidentMetrics(ctx context.Context, kind, subject string, from time.Time) (IncidentMetricsResponse, error) {
	q := url.Values{}
	if kind != "" {
		q.Set("kind", kind)
	}
	if subject != "" {
		q.Set("subject", subject)
	}
	if !from.IsZero() {
		q.Set("from", from.UTC().Format(time.RFC3339))
	}
	path := "/api/incident-metrics"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var out IncidentMetricsResponse
	_, err := c.do(ctx, http.MethodGet, path, nil, nil, &out)
	return out, err
}

// RecallRunbooks lists or recalls tenant runbooks matching f.
func (c *Client) RecallRunbooks(ctx context.Context, f RunbookFilter) ([]RunbookItem, error) {
	q := url.Values{}
	if f.Subject != "" {
		q.Set("subject", f.Subject)
	}
	if f.AlertType != "" {
		q.Set("alert_type", f.AlertType)
	}
	if f.Environment != "" {
		q.Set("environment", f.Environment)
	}
	if f.Fingerprint != "" {
		q.Set("fingerprint", f.Fingerprint)
	}
	if f.RecallOnly {
		q.Set("recall", "true")
	}
	if len(f.Versions) > 0 {
		keys := make([]string, 0, len(f.Versions))
		for k := range f.Versions {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if v := f.Versions[k]; v != "" {
				q.Add("version", k+"="+v)
			}
		}
	}
	path := "/api/runbooks"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	var out struct {
		Items []RunbookItem `json:"items"`
	}
	_, err := c.do(ctx, http.MethodGet, path, nil, nil, &out)
	return out.Items, err
}
