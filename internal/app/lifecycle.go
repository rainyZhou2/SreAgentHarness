package app

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/lifecyclehttp"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/work"
	"go-sre-harness/internal/workengine"
)

type LifecycleConfig struct {
	Tenant      string                         `json:"tenant"`
	Actor       string                         `json:"actor"`
	Endpoint    lifecyclehttp.Endpoint         `json:"endpoint"`
	Grants      []orchestration.LifecycleGrant `json:"grants"`
	Review      *ReviewConfig                  `json:"review,omitempty"`
	Concurrency int                            `json:"concurrency,omitempty"`
}

type ReviewConfig struct {
	Actor  string                   `json:"actor"`
	Alias  string                   `json:"alias"`
	Grants []workengine.ReviewGrant `json:"grants"`
}

func validateLifecycle(configs []LifecycleConfig, flags workengine.Flags) error {
	if len(configs) == 0 {
		return nil
	}
	if len(configs) > 32 || !flags.Actions || flags.ActionDryRun || !flags.RequireDistinctApprover || len(flags.Preauthorized) != 0 {
		return orchestration.ErrLifecycleScope
	}
	tenants := make(map[string]bool)
	for _, c := range configs {
		if c.Tenant == "" || c.Actor == "" || tenants[c.Tenant] || c.Concurrency < 0 || c.Concurrency > 16 || len(c.Grants) == 0 || len(c.Grants) > 256 {
			return orchestration.ErrLifecycleScope
		}
		tenants[c.Tenant] = true
		if err := c.Endpoint.Validate(); err != nil {
			return err
		}
		if r := c.Review; r != nil {
			if r.Actor == c.Actor || strings.TrimSpace(r.Actor) == "" || strings.TrimSpace(r.Alias) == "" || len(r.Grants) == 0 || len(r.Grants) > 256 {
				return workengine.ErrReviewScope
			}
			seen := map[workengine.ReviewGrant]bool{}
			for _, v := range r.Grants {
				if seen[v] || v.Tenant != c.Tenant || v.Stage == "" || v.Diff.Before == v.Diff.After || !slices.ContainsFunc(c.Grants, func(g orchestration.LifecycleGrant) bool {
					return reviewMatches(g, v)
				}) {
					return workengine.ErrReviewScope
				}
				seen[v] = true
			}
		}
	}
	return nil
}

func reviewMatches(g orchestration.LifecycleGrant, v workengine.ReviewGrant) bool {
	if v.Action != g.Action || v.ActionVersion != g.ActionVersion || v.Target != g.Target || v.Diff.Field != g.Field {
		return false
	}
	return v.Template == g.IncidentTemplate && v.TemplateVersion == g.IncidentVersion && v.Diff.Before == g.IncidentBefore && v.Diff.After == g.IncidentAfter ||
		v.Template == g.CorrectionTemplate && v.TemplateVersion == g.CorrectionVersion && v.Diff.Before == g.IncidentAfter && v.Diff.After == g.CorrectionAfter
}

type lifecycleSources map[string]lifecyclehttp.Source

func (a *App) observationSources(load func(context.Context, string, string) (work.Work, error)) error {
	if len(a.Config.Lifecycle) == 0 {
		return nil
	}
	a.sources = make(lifecycleSources)
	for _, cfg := range a.Config.Lifecycle {
		client, err := lifecyclehttp.New(cfg.Endpoint)
		if err != nil {
			return err
		}
		a.Host.OnClose(func(context.Context) error { client.Close(); return nil })
		a.sources[cfg.Tenant] = lifecyclehttp.Source{Client: client, Grants: cfg.Grants}
	}
	tool := lifecyclehttp.Observations(a.sources, load)
	if _, ok := a.Host.Tools.Lookup(tool.Desc.Name); ok {
		return errors.New("lifecycle tool already registered")
	}
	a.Host.Tools.Register(tool)
	return nil
}

func (a *App) buildLifecycle() error {
	if len(a.Config.Lifecycle) == 0 {
		return nil
	}
	if a.work.Actions == nil || a.work.Actions.DryRun {
		return orchestration.ErrLifecycleScope
	}
	a.work.Actions.RequireEffectVerification = true
	for _, cfg := range a.Config.Lifecycle {
		client := a.sources[cfg.Tenant].Client
		q := workengine.LifecycleQueue{Tenant: cfg.Tenant, Actor: cfg.Actor, Grants: cfg.Grants, Adapter: client, Concurrency: orInt(cfg.Concurrency, 4), Interval: time.Second}
		if err := a.work.ValidateLifecycle(q); err != nil {
			return err
		}
		a.lifecycle = append(a.lifecycle, func(ctx context.Context) error { return a.work.RunLifecycle(ctx, q) })
		if r := cfg.Review; r != nil {
			gw := a.Host.OfflineGateway
			if gw == nil || len(gw.Policy().Aliases[r.Alias]) == 0 || r.Alias == a.Host.Settings.ModelAlias {
				return errors.New("independent review requires a separate configured model alias")
			}
			for _, v := range r.Grants {
				tpl, ok := a.work.Service.Catalog.Get(v.Template)
				if !ok {
					return workengine.ErrReviewScope
				}
				idx, ok := tpl.Index(v.Stage)
				if !ok || tpl.Stages[idx].Action == nil || !slices.Contains(tpl.Stages[idx].Action.Allowed, v.Action) {
					return workengine.ErrReviewScope
				}
			}
			review := workengine.ReviewQueue{Tenant: q.Tenant, Concurrency: q.Concurrency, Interval: q.Interval, Observe: client.Review,
				Reviewer: workengine.ModelReviewer{Gateway: gw, Actor: r.Actor, Alias: r.Alias, Grants: r.Grants, RequireCorrectionTrial: true, RequireMitigationTrial: true}}
			a.lifecycle = append(a.lifecycle, func(ctx context.Context) error { return a.work.RunReviews(ctx, review) })
		}
	}
	return nil
}
