package lifecyclehttp

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/work"
)

type Source struct {
	Client *Client
	Grants []orchestration.LifecycleGrant
}

func Observations(sources map[string]Source, load func(context.Context, string, string) (work.Work, error)) *tools.Func {
	return &tools.Func{Desc: tools.Descriptor{
		Name: "lifecycle.observations", Version: "1", Risk: domain.RiskR0, Trust: "T3", Source: "native",
		Description: "Read the authorized observer's current measurements and available isolated comparisons for this Work. Read only. No experiment is started.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
	}, Fn: func(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
		call, ok := tools.CallInfoFrom(ctx)
		src := sources[call.TenantID]
		var in map[string]json.RawMessage
		if !ok || call.WorkID == "" || call.AttemptID == "" || src.Client == nil || len(args) > 256 || json.Unmarshal(args, &in) != nil || in == nil || len(in) != 0 {
			return nil, orchestration.ErrLifecycleScope
		}
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		w, err := load(ctx, call.TenantID, call.WorkID)
		if err != nil {
			return nil, err
		}
		subject := w.Goal.FailbackSubject()
		if w.ID != call.WorkID || w.TenantID != call.TenantID || subject == "" || !slices.ContainsFunc(src.Grants, func(g orchestration.LifecycleGrant) bool {
			return g.Subject == subject && g.Environment == w.Goal.Labels["environment"] &&
				((g.IncidentTemplate == w.Template.ID && g.IncidentVersion == w.Template.Version) || (w.IsImprovement() && g.CorrectionTemplate == w.Template.ID && g.CorrectionVersion == w.Template.Version))
		}) {
			return nil, orchestration.ErrLifecycleScope
		}
		key := cpkit.MustHash([]string{"observations.v1", w.TenantID, w.ID, call.AttemptID})
		var res json.RawMessage
		err = src.Client.post(ctx, "observations", key, map[string]string{"tenant": w.TenantID, "subject": subject, "work_id": w.ID, "environment": w.Goal.Labels["environment"]}, &res)
		return res, err
	}}
}
