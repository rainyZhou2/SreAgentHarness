package sre

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"time"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/world"
)

// Only non-secret, explicitly authorized transitions are visible to investigators.
type ConfigTransition struct {
	Target string `json:"target"`
	Key    string `json:"key"`
	From   string `json:"from"`
	To     string `json:"to"`
}

var configSymbol = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$`)

type configState struct {
	Metadata  objMeta
	Data      map[string]string
	Immutable bool
}

type configChanges struct {
	k     *kube
	rules []ConfigTransition
}

func (s configChanges) validate() error {
	if len(s.rules) > 128 {
		return fmt.Errorf("kubernetes: too many config transitions")
	}
	seen := map[ConfigTransition]bool{}
	for _, v := range s.rules {
		ns, name, err := s.k.nsName(v.Target, "configmap")
		if err != nil || len(ns) > 63 || len(name) > 253 || seen[v] || !configSymbol.MatchString(v.Key) || !configSymbol.MatchString(v.From) || !configSymbol.MatchString(v.To) || v.From == v.To {
			return fmt.Errorf("kubernetes: invalid or duplicate config transition")
		}
		seen[v] = true
	}
	return nil
}

func (s configChanges) read(ctx context.Context, target string) (configState, string, error) {
	var v configState
	ns, name, err := s.k.nsName(target, "configmap")
	if err != nil || !slices.ContainsFunc(s.rules, func(r ConfigTransition) bool { return r.Target == target }) {
		return v, "", capability.NotApplied("config target outside policy")
	}
	path := "/api/v1/namespaces/" + ns + "/configmaps/" + name
	if err := s.k.c.Get(ctx, path, nil, &v); err != nil {
		return configState{}, "", fmt.Errorf("read config target: %w", err)
	}
	m := v.Metadata
	if m.Name != name || m.Namespace != ns || m.DeletionTimestamp != nil || m.ResourceVersion == "" || m.UID == "" || v.Immutable {
		return configState{}, "", capability.NotApplied("missing config identity or immutable target")
	}
	return v, path, nil
}

func (s configChanges) collect(ctx context.Context, _ time.Time) (capability.Observation, error) {
	var o capability.Observation
	seen := map[string]bool{}
	for _, v := range s.rules {
		if seen[v.Target] {
			continue
		}
		state, _, err := s.read(ctx, v.Target)
		if err != nil {
			return capability.Observation{}, err
		}
		seen[v.Target] = true
		observeKubeIdentity(&o, v.Target, "configmap", state.Metadata)
		o.Facts = append(o.Facts, fact(v.Target, "resource_version", state.Metadata.ResourceVersion, world.TrustFirstParty))
	}
	return o, nil
}

func (s configChanges) tool() tools.Tool {
	return &tools.Func{Desc: tools.Descriptor{Name: "k8s.config_options", Version: "1", Risk: domain.RiskR0, Trust: "T2", Source: "native", TargetArg: "target",
		Description: "List currently available config.transition changes for an authorized ConfigMap. Options are capabilities, not diagnoses. Propose only with supporting observations; copy key, from and to verbatim from a single option. The key is a literal ConfigMap key, without any added field path prefix.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"target":{"type":"string"}},"required":["target"],"additionalProperties":false}`)}, Fn: func(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
		var arg struct{ Target string }
		if len(args) > 1024 || domain.CheckDecisionJSON(args) != nil || json.Unmarshal(args, &arg) != nil {
			return nil, fmt.Errorf("%w: invalid target", domain.ErrNotDispatched)
		}
		v, _, err := s.read(ctx, arg.Target)
		if err != nil {
			return nil, err
		}
		opts := []ConfigTransition{}
		for _, rule := range s.rules {
			if rule.Target == arg.Target && rule.From == v.Data[rule.Key] {
				opts = append(opts, rule)
			}
		}
		return json.Marshal(opts)
	}}
}

func (s configChanges) Descriptor() action.Descriptor {
	return action.Descriptor{Name: "config.transition", Version: "1", ResourceKinds: []string{"configmap"}, Risk: domain.RiskR2,
		Description:     "Change one non-secret ConfigMap key along an explicitly authorized transition.",
		InputSchema:     json.RawMessage(`{"type":"object","properties":{"key":{"type":"string"},"from":{"type":"string"},"to":{"type":"string"}},"required":["key","from","to"],"additionalProperties":false}`),
		IdempotencyMode: action.IdemQueryBeforeRetry, SupportsDryRun: true, VersionFact: "resource_version", BlastRadius: "single_config_key", Timeout: 20 * time.Second}
}

var errConfigFieldPath = errors.New("proposal used a preview field path in place of a config key")

func (s configChanges) transition(p action.Plan) (ConfigTransition, error) {
	var args struct{ Key, From, To string }
	d := json.NewDecoder(bytes.NewReader(p.Args))
	d.DisallowUnknownFields()
	if len(p.Args) > 1024 || domain.CheckDecisionJSON(p.Args) != nil || d.Decode(&args) != nil || d.Decode(new(json.RawMessage)) != io.EOF {
		return ConfigTransition{}, capability.NotApplied("invalid config change")
	}
	v := ConfigTransition{p.TargetRef, args.Key, args.From, args.To}
	if p.TargetUID == "" || p.TargetVersion == "" {
		return ConfigTransition{}, capability.NotApplied("missing config identity")
	}
	if !slices.Contains(s.rules, v) {
		if key, ok := strings.CutPrefix(v.Key, "data."); ok && !slices.ContainsFunc(s.rules, func(r ConfigTransition) bool { return r.Target == v.Target && r.Key == v.Key }) {
			v.Key = key
			if slices.Contains(s.rules, v) {
				return ConfigTransition{}, errConfigFieldPath
			}
		}
		return ConfigTransition{}, capability.NotApplied("missing config authorization or pin")
	}
	return v, nil
}

func (s configChanges) check(ctx context.Context, p action.Plan) (ConfigTransition, string, error) {
	a, err := s.transition(p)
	if err != nil {
		return a, "", err
	}
	cur, path, err := s.read(ctx, p.TargetRef)
	if err != nil {
		return a, "", err
	}
	if cur.Metadata.UID != p.TargetUID || cur.Metadata.ResourceVersion != p.TargetVersion || cur.Data[a.Key] != a.From {
		return a, "", capability.NotApplied("config changed since plan")
	}
	return a, path, nil
}

func (s configChanges) Preflight(ctx context.Context, p action.Plan) (action.PreflightResult, error) {
	a, _, err := s.check(ctx, p)
	if err != nil {
		if errors.Is(err, errConfigFieldPath) {
			return action.PreflightResult{InvalidArguments: true, Reasons: []string{errConfigFieldPath.Error()}}, nil
		}
		return refused("config scope or current state could not be verified"), nil
	}
	return action.PreflightResult{
		Allowed: true, TargetVersion: p.TargetVersion, ResolvedEffectHash: cpkit.MustHash(a),
		Preview: &action.ChangePreview{
			Provenance:           action.PreviewLocalComputed,
			Diffs:                []action.FieldDiff{{Field: "data." + a.Key, Before: a.From, After: a.To}},
			EstimatedImpact:      "one configuration key; dependent consumers may reload asynchronously",
			RollbackPrerequisite: "separately authorize a reverse transition at the new version",
		},
	}, nil
}

func (s configChanges) Execute(ctx context.Context, p action.Plan, key string) (json.RawMessage, error) {
	a, path, err := s.check(ctx, p)
	if err != nil {
		return nil, capability.BeforeWrite(err)
	}
	if key == "" || key != p.EffectKey || p.ResolvedEffectHash != cpkit.MustHash(a) {
		return nil, capability.NotApplied("config intent changed")
	}
	patch := map[string]any{"metadata": map[string]any{"resourceVersion": p.TargetVersion, "uid": p.TargetUID, "annotations": map[string]string{effectKeyAnno: key}}, "data": map[string]string{a.Key: a.To}}
	var got configState
	if err := s.k.patch(ctx, path, "application/merge-patch+json", patch, &got); err != nil {
		return nil, err
	}
	if got.Metadata.UID != p.TargetUID || !annotated(got.Metadata, key) || got.Data[a.Key] != a.To {
		return nil, fmt.Errorf("config receipt mismatch")
	}
	return s.k.actionResult(map[string]any{"resource_version": got.Metadata.ResourceVersion, "key": a.Key})
}

func (s configChanges) Inspect(ctx context.Context, p action.Plan) (action.InspectResult, error) {
	a, err := s.transition(p)
	if err != nil {
		return action.InspectResult{}, err
	}
	v, _, err := s.read(ctx, p.TargetRef)
	if err != nil {
		return action.InspectResult{}, err
	}
	if v.Metadata.UID != p.TargetUID || p.ResolvedEffectHash != cpkit.MustHash(a) {
		return action.InspectResult{}, nil
	}
	applied := annotated(v.Metadata, p.EffectKey)
	if !applied && v.Metadata.ResourceVersion != p.TargetVersion {
		return action.InspectResult{}, nil
	}
	ready := applied && v.Data[a.Key] == a.To
	return action.InspectResult{Applied: &applied, Ready: &ready, ObservedVersion: v.Metadata.ResourceVersion}, nil
}
