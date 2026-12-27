package sre

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	discovery "k8s.io/api/discovery/v1"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/world"
)

type kubeMetadata struct {
	Metadata objMeta `json:"metadata"`
}

type topologyService struct {
	Metadata objMeta `json:"metadata"`
	Spec     struct {
		Type                     string `json:"type"`
		PublishNotReadyAddresses bool   `json:"publishNotReadyAddresses"`
	} `json:"spec"`
}

type topologySlice struct {
	Metadata  objMeta `json:"metadata"`
	Endpoints []struct {
		TargetRef  *struct{ Kind, Name, Namespace, UID string } `json:"targetRef"`
		Conditions discovery.EndpointConditions                 `json:"conditions"`
	} `json:"endpoints"`
}

// Status bodies and continuation tokens must not reach collector health reports.
func topologyReadError(err error) error {
	var status *capability.StatusError
	switch {
	case errors.As(err, &status):
		return &capability.StatusError{Method: status.Method, Path: status.Path, Code: status.Code}
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	default:
		return errors.New("the Kubernetes list request or response decoding failed")
	}
}

// In discovery mode a partial list would retract real edges. Validate each
// namespace-scoped collection and index only live identities from this poll.
func topologyList[T any](ctx context.Context, c *kubernetes, ns, path string, maxItems int, metadata func(*T) objMeta) ([]T, map[string]string, error) {
	items, err := readKubeList[T](ctx, c.k, path, nil, maxItems, c.cfg.DiscoverServices)
	if err != nil || !c.cfg.DiscoverServices {
		return items, nil, err
	}
	ids := make(map[string]string, len(items))
	active := items[:0]
	for i := range items {
		m := metadata(&items[i])
		if _, duplicate := ids[m.Name]; duplicate || m.Namespace != ns || !dns1123.MatchString(m.Name) || len(m.Name) > 253 || m.UID == "" || len(m.UID) > 128 {
			return nil, nil, errors.New("invalid or duplicate Kubernetes object identity")
		}
		if m.DeletionTimestamp != nil {
			ids[m.Name] = ""
			continue
		}
		ids[m.Name] = m.UID
		active = append(active, items[i])
	}
	return active, ids, nil
}

// A nil index retains the original name-only join for legacy collectors.
func topologyOwner(m objMeta, kind string, ids map[string]string) string {
	name := ""
	for _, ow := range m.OwnerReferences {
		if !ow.Controller {
			continue
		}
		if name != "" || ow.Kind != kind || ids != nil && (ow.UID == "" || ids[ow.Name] != ow.UID) {
			return ""
		}
		name = ow.Name
	}
	return name
}

type serviceBackends struct {
	pods           map[string]bool
	partial        bool
	requireServing bool
	external       bool
}

func (c *kubernetes) observeServiceTopology(ctx context.Context, o *capability.Observation, ns string, podIDs, podDeployments map[string]string, now time.Time) error {
	services, ids, err := topologyList(ctx, c, ns, "/api/v1/namespaces/"+ns+"/services", 2000, func(s *topologyService) objMeta { return s.Metadata })
	if err != nil {
		return fmt.Errorf("list services: %w", err)
	}
	parts, _, err := topologyList(ctx, c, ns, "/apis/discovery.k8s.io/v1/namespaces/"+ns+"/endpointslices", 2000, func(s *topologySlice) objMeta { return s.Metadata })
	if err != nil {
		return fmt.Errorf("list endpointslices: %w", err)
	}
	backends := make(map[string]*serviceBackends, len(services))
	for _, svc := range services {
		backends[svc.Metadata.Name] = &serviceBackends{pods: make(map[string]bool), requireServing: svc.Spec.PublishNotReadyAddresses, external: svc.Spec.Type == "ExternalName"}
	}
	const maxEndpoints = 20000
	total := 0
	for _, part := range parts {
		if err := ctx.Err(); err != nil {
			return err
		}
		total += len(part.Endpoints)
		if total > maxEndpoints {
			return fmt.Errorf("endpoint count exceeds %d", maxEndpoints)
		}
		name := part.Metadata.Labels[discovery.LabelServiceName]
		b := backends[name]
		if b == nil || b.external {
			continue
		}
		if topologyOwner(part.Metadata, "Service", ids) != name {
			b.partial = true
			continue
		}
		for _, ep := range part.Endpoints {
			p := ep.TargetRef
			if p == nil || p.Kind != "Pod" || p.Namespace != ns || p.UID == "" || podIDs[p.Name] != p.UID {
				b.partial = true
				continue
			}
			cond := ep.Conditions
			if cond.Ready == nil || b.requireServing && cond.Serving == nil {
				b.partial = true
			}
			ready := cond.Ready != nil && *cond.Ready && (cond.Terminating == nil || !*cond.Terminating) &&
				(cond.Serving != nil && *cond.Serving || cond.Serving == nil && !b.requireServing)
			if prev, seen := b.pods[p.Name]; seen && prev != ready {
				b.partial = true
				ready = false
			}
			b.pods[p.Name] = ready
		}
	}
	until := now.Add(3 * c.cfg.CollectEvery.D())
	for _, svc := range services {
		ref := "service://" + ns + "/" + svc.Metadata.Name
		observeKubeIdentity(o, ref, "service", svc.Metadata)
		b := backends[svc.Metadata.Name]
		deployments := make(map[string]bool)
		count := 0
		for _, name := range slices.Sorted(maps.Keys(b.pods)) {
			if !b.pods[name] {
				continue
			}
			o.Relations = append(o.Relations, world.Relation{FromRef: ref, Type: "backed_by", ToRef: "pod://" + ns + "/" + name})
			count++
			if dep := podDeployments[name]; dep != "" {
				deployments[dep] = true
			}
		}
		for _, dep := range slices.Sorted(maps.Keys(deployments)) {
			o.Relations = append(o.Relations, world.Relation{FromRef: ref, Type: "deployed_as", ToRef: dep})
		}
		coverage := "complete"
		if b.external {
			coverage = "external"
		} else if b.partial {
			coverage = "partial"
		}
		for _, f := range []world.Fact{
			fact(ref, "ready_backends", strconv.Itoa(count), world.TrustFirstParty),
			fact(ref, "endpoint_coverage", coverage, world.TrustFirstParty),
		} {
			f.ExpiresAt = &until
			o.Facts = append(o.Facts, f)
		}
	}
	return nil
}
