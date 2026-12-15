package sre

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/tools"
	"go-sre-harness/internal/world"
)

// ConfigCenterConfig configures read-only ingestion of configuration releases
// (from an external Config Center HTTP API / webhook and/or Kubernetes
// ConfigMap revision digests) into World facts, dependency relations and
// change-ledger events (§9.1 #4).
type ConfigCenterConfig struct {
	capability.HTTPConfig
	ReleasesPath    string              `json:"releases_path,omitempty"`     // default /api/v1/config-releases
	WatchConfigMaps bool                `json:"watch_config_maps,omitempty"` // observe ConfigMap digests via kubernetes client
	CollectEvery    capability.Duration `json:"collect_every,omitempty"`     // default 2m
	MaxReleases     int                 `json:"max_releases,omitempty"`      // default 500
}

type configRelease struct {
	ID              string    `json:"id"`
	Namespace       string    `json:"namespace,omitempty"`
	Name            string    `json:"name"`
	Version         string    `json:"version"`
	PreviousVersion string    `json:"previous_version,omitempty"`
	TargetSubjects  []string  `json:"target_subjects,omitempty"`
	DependsOn       []string  `json:"depends_on,omitempty"`
	Actor           string    `json:"actor,omitempty"`
	Phase           string    `json:"phase,omitempty"`
	Summary         string    `json:"summary,omitempty"`
	EffectiveAt     time.Time `json:"effective_at"`
}

func (r configRelease) configRef() string {
	if r.Namespace == "" {
		return "config://" + r.Name
	}
	return "config://" + r.Namespace + "/" + r.Name
}

type configCenter struct {
	capability.Base
	cfg ConfigCenterConfig
	c   *capability.Client
	k   *kube

	mu           sync.Mutex
	seenReleases map[string]string
	seenDigests  map[string]string
}

func newConfigCenter(cfg ConfigCenterConfig, k *kubernetes) (*configCenter, error) {
	if cfg.ReleasesPath == "" {
		cfg.ReleasesPath = "/api/v1/config-releases"
	}
	if cfg.CollectEvery == 0 {
		cfg.CollectEvery = capability.Duration(2 * time.Minute)
	}
	if cfg.MaxReleases <= 0 {
		cfg.MaxReleases = 500
	}
	var client *capability.Client
	if strings.TrimSpace(cfg.URL) != "" {
		var err error
		client, err = capability.NewClient(cfg.HTTPConfig)
		if err != nil {
			return nil, fmt.Errorf("config_center: %w", err)
		}
	}
	var kc *kube
	if cfg.WatchConfigMaps {
		if k == nil || k.k == nil {
			return nil, fmt.Errorf("config_center: watch_config_maps requires the kubernetes section")
		}
		kc = k.k
	}
	if client == nil && kc == nil {
		return nil, fmt.Errorf("config_center: configure url or watch_config_maps")
	}
	return &configCenter{
		cfg:          cfg,
		c:            client,
		k:            kc,
		seenReleases: map[string]string{},
		seenDigests:  map[string]string{},
	}, nil
}

func (cc *configCenter) ID() string      { return "configcenter" }
func (cc *configCenter) Version() string { return "1" }

func (cc *configCenter) RegisterEvents(r capability.EventRegistry) error {
	return r.AddSource("configcenter", capability.NormalizerFunc(cc.normalizeWebhook))
}

func (cc *configCenter) RegisterWorld(r capability.WorldRegistry) error {
	if cc.cfg.CollectEvery <= 0 {
		return nil
	}
	return r.AddCollector("revisions", cc.cfg.CollectEvery.D(), capability.CollectorFunc(cc.collect))
}

func (cc *configCenter) RegisterTools(r capability.ToolRegistry) error {
	return r.AddTool(&tools.Func{
		Desc: tools.Descriptor{
			Name:      "sre.config_revisions",
			Version:   "1",
			Risk:      domain.RiskR0,
			Trust:     "T2",
			Source:    "native",
			TargetArg: "subject",
			Description: "Read-only query of configuration releases and bound ConfigMap digests for a resource subject, " +
				"returning version transitions, dependency bindings and effective timestamps.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"subject":{"type":"string"},` +
				`"namespace":{"type":"string"},"as_of":{"type":"string","description":"optional RFC 3339 historical cutoff"}},` +
				`"additionalProperties":false}`),
		},
		Fn: cc.queryRevisionsTool,
	})
}

func (cc *configCenter) normalizeWebhook(_ context.Context, tenantID string, _ http.Header, body []byte, now time.Time) ([]eventing.Envelope, error) {
	if len(body) > 256<<10 {
		return nil, fmt.Errorf("configcenter: payload exceeds 256 KiB")
	}
	releases, err := decodeConfigReleases(body)
	if err != nil {
		return nil, err
	}
	if len(releases) > cc.cfg.MaxReleases {
		return nil, fmt.Errorf("configcenter: %d releases exceed max_releases %d", len(releases), cc.cfg.MaxReleases)
	}
	var out []eventing.Envelope
	for _, rel := range releases {
		out = append(out, releaseEnvelopes(tenantID, rel, now)...)
	}
	return out, nil
}

func decodeConfigReleases(raw []byte) ([]configRelease, error) {
	var list []configRelease
	if err := json.Unmarshal(raw, &list); err == nil {
		return list, nil
	}
	var wrapped struct {
		Items []configRelease `json:"items"`
	}
	if err := json.Unmarshal(raw, &wrapped); err == nil && wrapped.Items != nil {
		return wrapped.Items, nil
	}
	var single configRelease
	if err := json.Unmarshal(raw, &single); err != nil {
		return nil, fmt.Errorf("configcenter: decode releases: %w", err)
	}
	if single.Name == "" && single.ID == "" {
		return nil, fmt.Errorf("configcenter: release name or id is required")
	}
	return []configRelease{single}, nil
}

func releaseEnvelopes(tenantID string, rel configRelease, now time.Time) []eventing.Envelope {
	if rel.Name == "" {
		return nil
	}
	eff := rel.EffectiveAt
	if eff.IsZero() {
		eff = now
	}
	targets := normalizeConfigTargets(rel)
	changeBase := firstNonEmptyStr(rel.ID, rel.Name+"@"+rel.Version)
	var out []eventing.Envelope
	for _, sub := range targets {
		changeID := changeBase + ":" + sub
		summary := rel.Summary
		if summary == "" {
			summary = fmt.Sprintf("config %s updated to %s", rel.Name, rel.Version)
		}
		out = append(out, eventing.Envelope{
			ID:         changeID,
			TenantID:   tenantID,
			Source:     "configcenter",
			Type:       "config.released",
			SubjectRef: sub,
			OccurredAt: eff,
			Labels: map[string]string{
				"change_id":   changeID,
				"config_ref":  rel.configRef(),
				"config_name": rel.Name,
				"before":      rel.PreviousVersion,
				"after":       rel.Version,
				"revision":    rel.Version,
				"actor":       rel.Actor,
				"phase":       rel.Phase,
				"summary":     cpkit.Truncate(summary, 240),
			},
		})
	}
	return out
}

func normalizeConfigTargets(rel configRelease) []string {
	var out []string
	seen := map[string]bool{}
	for _, raw := range rel.TargetSubjects {
		ref, err := cpkit.NormalizeRef(raw)
		if err == nil && !seen[ref] {
			seen[ref] = true
			out = append(out, ref)
		}
	}
	if len(out) == 0 {
		if ref, err := cpkit.NormalizeRef(rel.configRef()); err == nil {
			out = append(out, ref)
		}
	}
	sort.Strings(out)
	return out
}

func (cc *configCenter) fetchReleases(ctx context.Context, subject string) ([]configRelease, error) {
	if cc.c == nil {
		return nil, nil
	}
	q := url.Values{}
	if subject != "" {
		q.Set("subject", subject)
	}
	var raw json.RawMessage
	if err := cc.c.Get(ctx, cc.cfg.ReleasesPath, q, &raw); err != nil {
		return nil, err
	}
	list, err := decodeConfigReleases(raw)
	if err != nil {
		return nil, err
	}
	if len(list) > cc.cfg.MaxReleases {
		list = list[:cc.cfg.MaxReleases]
	}
	return list, nil
}

func (cc *configCenter) collect(ctx context.Context, now time.Time) (capability.Observation, error) {
	var obs capability.Observation
	if cc.c != nil {
		releases, err := cc.fetchReleases(ctx, "")
		if err != nil {
			return obs, err
		}
		for _, rel := range releases {
			if rel.Name == "" || rel.Version == "" {
				continue
			}
			cfgRef, err := cpkit.NormalizeRef(rel.configRef())
			if err != nil {
				continue
			}
			eff := rel.EffectiveAt
			if eff.IsZero() {
				eff = now
			}
			obs.Facts = append(obs.Facts,
				world.Fact{SubjectRef: cfgRef, Predicate: "config_version", Value: cpkit.Truncate(rel.Version, 160), ValidFrom: eff, ObservedAt: now},
				world.Fact{SubjectRef: cfgRef, Predicate: "config_effective_at", Value: eff.UTC().Format(time.RFC3339), ValidFrom: eff, ObservedAt: now},
			)
			for _, dep := range rel.DependsOn {
				if depRef, err := cpkit.NormalizeRef(dep); err == nil {
					obs.Relations = append(obs.Relations, world.Relation{FromRef: cfgRef, Type: "depends_on", ToRef: depRef, ValidFrom: eff})
				}
			}
			for _, target := range normalizeConfigTargets(rel) {
				if target != cfgRef {
					obs.Relations = append(obs.Relations, world.Relation{FromRef: target, Type: "depends_on", ToRef: cfgRef, ValidFrom: eff})
					obs.Facts = append(obs.Facts, world.Fact{
						SubjectRef: target,
						Predicate:  "config_version:" + rel.Name,
						Value:      cpkit.Truncate(rel.Version, 160),
						ValidFrom:  eff,
						ObservedAt: now,
					})
				}
				key := cfgRef + "|" + target
				cc.mu.Lock()
				prev, seen := cc.seenReleases[key]
				changed := !seen || prev != rel.Version
				cc.seenReleases[key] = rel.Version
				cc.mu.Unlock()
				if changed {
					if seen && rel.PreviousVersion == "" {
						rel.PreviousVersion = prev
					}
					obs.Events = append(obs.Events, releaseEnvelopes("", rel, now)...)
				}
			}
		}
	}

	if cc.k != nil {
		if err := cc.collectConfigMaps(ctx, now, &obs); err != nil {
			return obs, err
		}
	}
	return obs, nil
}

type configMapSnapshot struct {
	ConfigMapRef   string   `json:"config_map_ref"`
	ResourceVer    string   `json:"resource_version"`
	Digest         string   `json:"digest"`
	KeyCount       int      `json:"key_count"`
	TargetSubjects []string `json:"target_subjects,omitempty"`
}

func (cc *configCenter) listConfigMaps(ctx context.Context, filterNS string) ([]configMapSnapshot, error) {
	if cc.k == nil {
		return nil, nil
	}
	var out []configMapSnapshot
	for _, ns := range cc.k.namespaces() {
		if filterNS != "" && ns != filterNS {
			continue
		}
		var list v1.ConfigMapList
		if err := cc.k.c.Get(ctx, "/api/v1/namespaces/"+ns+"/configmaps", url.Values{"limit": {"500"}}, &list); err != nil {
			return nil, err
		}
		for _, cm := range list.Items {
			if strings.HasPrefix(cm.Name, "kube-root-ca") {
				continue
			}
			cmRef, err := cpkit.NormalizeRef("configmap://" + ns + "/" + cm.Name)
			if err != nil {
				continue
			}
			digest, keyCount := digestConfigMap(cm)
			targets := boundSubjectsForConfigMap(ns, cm)
			out = append(out, configMapSnapshot{
				ConfigMapRef:   cmRef,
				ResourceVer:    cm.ResourceVersion,
				Digest:         digest,
				KeyCount:       keyCount,
				TargetSubjects: targets,
			})
		}
	}
	return out, nil
}

func (cc *configCenter) collectConfigMaps(ctx context.Context, now time.Time, obs *capability.Observation) error {
	snaps, err := cc.listConfigMaps(ctx, "")
	if err != nil {
		return err
	}
	for _, s := range snaps {
		obs.Facts = append(obs.Facts,
			world.Fact{SubjectRef: s.ConfigMapRef, Predicate: "config_digest", Value: s.Digest, ValidFrom: now, ObservedAt: now},
			world.Fact{SubjectRef: s.ConfigMapRef, Predicate: "resource_version", Value: s.ResourceVer, ValidFrom: now, ObservedAt: now},
		)
		for _, target := range s.TargetSubjects {
			obs.Relations = append(obs.Relations, world.Relation{FromRef: target, Type: "depends_on", ToRef: s.ConfigMapRef, ValidFrom: now})
			obs.Facts = append(obs.Facts, world.Fact{
				SubjectRef: target,
				Predicate:  "configmap_digest:" + s.ConfigMapRef,
				Value:      s.Digest,
				ValidFrom:  now,
				ObservedAt: now,
			})
		}
		cc.mu.Lock()
		prev, seen := cc.seenDigests[s.ConfigMapRef]
		cc.seenDigests[s.ConfigMapRef] = s.Digest
		cc.mu.Unlock()
		if seen && prev != s.Digest {
			targets := s.TargetSubjects
			if len(targets) == 0 {
				targets = []string{s.ConfigMapRef}
			}
			for _, target := range targets {
				changeID := fmt.Sprintf("cm:%s:%s:%s", s.ConfigMapRef, s.Digest, target)
				obs.Events = append(obs.Events, eventing.Envelope{
					ID:         changeID,
					Source:     "configcenter",
					Type:       "config.updated",
					SubjectRef: target,
					OccurredAt: now,
					Labels: map[string]string{
						"change_id":  changeID,
						"config_ref": s.ConfigMapRef,
						"before":     prev,
						"after":      s.Digest,
						"revision":   s.ResourceVer,
						"summary":    fmt.Sprintf("%s digest changed (%s -> %s)", s.ConfigMapRef, prev, s.Digest),
					},
				})
			}
		}
	}
	return nil
}

// digestConfigMap hashes sorted key names and values without storing raw payload values.
func digestConfigMap(cm v1.ConfigMap) (string, int) {
	keys := make([]string, 0, len(cm.Data)+len(cm.BinaryData))
	for k := range cm.Data {
		keys = append(keys, "d:"+k)
	}
	for k := range cm.BinaryData {
		keys = append(keys, "b:"+k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		h.Write([]byte{0})
		if name, ok := strings.CutPrefix(k, "d:"); ok {
			valSum := sha256.Sum256([]byte(cm.Data[name]))
			h.Write(valSum[:])
		} else if name, ok := strings.CutPrefix(k, "b:"); ok {
			valSum := sha256.Sum256(cm.BinaryData[name])
			h.Write(valSum[:])
		}
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil))[:16], len(keys)
}

func boundSubjectsForConfigMap(ns string, cm v1.ConfigMap) []string {
	var rawTargets []string
	if v := strings.TrimSpace(cm.Annotations["sre-harness.io/target-subject"]); v != "" {
		for _, part := range strings.Split(v, ",") {
			if p := strings.TrimSpace(part); p != "" {
				rawTargets = append(rawTargets, p)
			}
		}
	}
	for _, key := range []string{"app.kubernetes.io/name", "app", "app.kubernetes.io/part-of"} {
		if app := strings.TrimSpace(cm.Labels[key]); app != "" && dns1123.MatchString(app) {
			rawTargets = append(rawTargets, "deployment://"+ns+"/"+app)
			break
		}
	}
	seen := map[string]bool{}
	var out []string
	for _, r := range rawTargets {
		if ref, err := cpkit.NormalizeRef(r); err == nil && !seen[ref] {
			seen[ref] = true
			out = append(out, ref)
		}
	}
	sort.Strings(out)
	return out
}

func (cc *configCenter) queryRevisionsTool(ctx context.Context, _ string, raw json.RawMessage) (json.RawMessage, error) {
	var args struct {
		Subject   string    `json:"subject"`
		Namespace string    `json:"namespace"`
		AsOf      time.Time `json:"as_of"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, fmt.Errorf("invalid arguments: %w", err)
		}
	}
	var normSubject string
	if args.Subject != "" {
		ref, err := cpkit.NormalizeRef(args.Subject)
		if err != nil {
			return nil, fmt.Errorf("invalid subject %q: %w", args.Subject, err)
		}
		normSubject = ref
	}

	releases, err := cc.fetchReleases(ctx, normSubject)
	if err != nil {
		return nil, err
	}
	var filteredReleases []configRelease
	for _, rel := range releases {
		if !args.AsOf.IsZero() && !rel.EffectiveAt.IsZero() && rel.EffectiveAt.After(args.AsOf) {
			continue
		}
		if args.Namespace != "" && rel.Namespace != "" && rel.Namespace != args.Namespace {
			continue
		}
		if normSubject != "" {
			matched := false
			for _, sub := range normalizeConfigTargets(rel) {
				if sub == normSubject {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		filteredReleases = append(filteredReleases, rel)
	}

	configMaps, err := cc.listConfigMaps(ctx, args.Namespace)
	if err != nil {
		return nil, err
	}
	var filteredCMs []configMapSnapshot
	for _, cm := range configMaps {
		if normSubject != "" && cm.ConfigMapRef != normSubject {
			matched := false
			for _, sub := range cm.TargetSubjects {
				if sub == normSubject {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		filteredCMs = append(filteredCMs, cm)
	}

	return json.Marshal(map[string]any{
		"releases":    filteredReleases,
		"config_maps": filteredCMs,
	})
}
