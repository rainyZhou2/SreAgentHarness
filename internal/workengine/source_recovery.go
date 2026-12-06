package workengine

import (
	"context"
	"fmt"
	"sort"

	"go-sre-harness/internal/eventhistory"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/orchestration"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/plugin"
)

func newSourceRecovery(o Options, ingestor *orchestration.Ingestor) (*orchestration.SourceRecovery, error) {
	reconcilers := map[string]eventing.SourceReconciler{}
	for _, extension := range o.Extensions {
		contributor, ok := extension.(plugin.SourceReconcilers)
		if !ok {
			continue
		}
		for name, reconciler := range contributor.SourceReconcilers() {
			if _, exists := reconcilers[name]; exists {
				return nil, fmt.Errorf("source reconciler %q is registered twice", name)
			}
			if name == "" || reconciler == nil {
				return nil, fmt.Errorf("source reconciler %q is invalid", name)
			}
			reconcilers[name] = reconciler
		}
	}
	var targets []orchestration.SourceTarget
	for source, policy := range o.Config.EventSources {
		if policy.Disabled {
			continue
		}
		var authority string
		if policy.History != nil {
			if reconcilers[source] != nil || len(policy.Tenants) == 0 {
				return nil, fmt.Errorf("work.event_sources.%s.history requires explicit tenants and a single history reconciler", source)
			}
			client, err := eventhistory.New(source, *policy.History)
			if err != nil {
				return nil, fmt.Errorf("work.event_sources.%s.history: %w", source, err)
			}
			reconcilers[source], authority = client, client.Authority()
		}
		if reconcilers[source] == nil {
			continue
		}
		tenants := append([]string(nil), policy.Tenants...)
		sort.Strings(tenants)
		for _, tenantID := range tenants {
			if tenantID != "" {
				targets = append(targets, orchestration.SourceTarget{TenantID: tenantID, Source: source, Authority: authority})
			}
		}
	}
	if len(targets) == 0 {
		return nil, nil
	}
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].Source == targets[j].Source {
			return targets[i].TenantID < targets[j].TenantID
		}
		return targets[i].Source < targets[j].Source
	})
	return &orchestration.SourceRecovery{Store: o.Store, Ingestor: ingestor, Reconcilers: reconcilers, Targets: targets,
		Owner: o.Owner, Clock: o.Store.Clock, Log: o.Log}, nil
}

type eventWindows struct {
	outcome.WindowedEventSource
	authorities map[string]map[string]string
	policies    map[string]eventing.SourcePolicy
}

func newEventWindows(store outcome.WindowedEventSource, targets []orchestration.SourceTarget,
	policies map[string]eventing.SourcePolicy) eventWindows {
	active := make(map[string]map[string]string)
	for _, target := range targets {
		sources := active[target.TenantID]
		if sources == nil {
			sources = make(map[string]string)
			active[target.TenantID] = sources
		}
		sources[target.Source] = target.Authority
	}
	return eventWindows{WindowedEventSource: store, authorities: active, policies: policies}
}

func (s eventWindows) CountEventWindow(ctx context.Context, q eventing.WindowQuery) (eventing.WindowCount, error) {
	q.Authorities = make(map[string]string, len(q.Sources))
	for _, source := range q.Sources {
		if authority, active := s.authorities[q.TenantID][source]; active && s.policies[source].AllowsType(q.EventType) {
			q.Authorities[source] = authority
		}
	}
	return s.WindowedEventSource.CountEventWindow(ctx, q)
}
