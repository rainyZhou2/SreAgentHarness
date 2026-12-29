package sre

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/tools"
)

type ThreeFSConfig struct {
	capability.HTTPConfig
	Cluster       string            `json:"cluster"`
	ConfigVersion string            `json:"config_version"`
	PolicyHash    string            `json:"policy_hash"`
	Jobs          map[string]string `json:"jobs"`
}

type checkpointSource struct {
	tenant, cluster, version, policy string
	client                           *capability.Client
	jobs                             map[string]string
}

func bindCheckpoint(tenant string, cfg ThreeFSConfig, t *training) error {
	if tenant == "" || t == nil || len(cfg.Jobs) == 0 || !diagnosisIDPattern.MatchString(cfg.Cluster) || cfg.ConfigVersion == "" || cfg.ConfigVersion == "unknown" || !advisoryDigest.MatchString(cfg.PolicyHash) {
		return fmt.Errorf("threefs_sentinel requires tenant, training jobs, cluster, config_version and policy_hash")
	}
	c, err := advisoryClient(cfg.HTTPConfig)
	if err != nil {
		return fmt.Errorf("threefs_sentinel: %w", err)
	}
	for ref, id := range cfg.Jobs {
		if _, ok := t.byRef[ref]; !ok || !diagnosisIDPattern.MatchString(id) {
			return fmt.Errorf("invalid threefs_sentinel training job binding %q", ref)
		}
	}
	source := checkpointSource{tenant, cfg.Cluster, cfg.ConfigVersion, cfg.PolicyHash, c, maps.Clone(cfg.Jobs)}
	t.checkpoint = &tools.Func{Desc: tools.Descriptor{Name: "training.checkpoint_storage", Version: "1", Risk: domain.RiskR0, Trust: "T3", Source: "native", TargetArg: "job",
		Description: "Read 3FS Sentinel checkpoint latency and storage co-occurrence in one current mapped window. Cannot prove shard integrity, causality, recovery or permission to act.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"job":{"type":"string"}},"required":["job"],"additionalProperties":false}`)}, Fn: source.read}
	return nil
}

type checkpointMeta struct {
	ClusterID, SnapshotHash, PolicyHash, Access, ConfigVersion string
	Current, Complete, LastCaptureComplete                     bool
	Stale                                                      *bool
	ServerTime, ObservedAt, ValidUntil                         time.Time
}

func (s checkpointSource) valid(m checkpointMeta, date time.Time) bool {
	return m.Access == "viewer" && m.ClusterID == s.cluster && m.ConfigVersion == s.version && m.PolicyHash == s.policy && advisoryDigest.MatchString(m.SnapshotHash) &&
		m.Current && m.Complete && m.LastCaptureComplete && m.Stale != nil && !*m.Stale && m.ServerTime.Sub(date).Abs() <= 5*time.Second &&
		!m.ObservedAt.IsZero() && !m.ObservedAt.After(m.ServerTime) && m.ValidUntil.After(m.ServerTime) && m.ValidUntil.After(time.Now())
}

type checkpointTrends struct {
	Meta checkpointMeta
	Data struct {
		ClusterID, PolicyHash string
		Recomputed            bool
		Frames                []struct {
			ConfigVersion, SnapshotHash string
			ObservedAt                  time.Time
			Complete                    bool
			WorkloadTotal               int
			Workloads                   []struct {
				ID, Kind, Mapping, ChainTableID, TableVersion, CoOccurrence, Causality string
				WindowStart, WindowEnd                                                 time.Time
				ObservedP99Ms                                                          *float64
			}
		}
	}
}

func (s checkpointSource) read(ctx context.Context, _ string, args json.RawMessage) (json.RawMessage, error) {
	var a struct{ Job string }
	if err := advisoryArgs(ctx, s.tenant, args, &a); err != nil {
		return nil, err
	}
	id, ok := s.jobs[a.Job]
	if !ok {
		return nil, fmt.Errorf("%w: unknown 3FS Sentinel binding", domain.ErrNotDispatched)
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	q := url.Values{"cluster": {s.cluster}, "policyHash": {s.policy}}
	var overview struct{ Meta checkpointMeta }
	date, err := advisoryGet(ctx, s.client, "/api/v1/overview", q, &overview)
	if err != nil {
		return nil, err
	}
	m := overview.Meta
	if !s.valid(m, date) {
		return nil, errAdvisoryEvidence
	}
	q.Set("hash", m.SnapshotHash)
	q.Set("workload", id)
	q.Set("limit", "1")
	var reply checkpointTrends
	date, err = advisoryGet(ctx, s.client, "/api/v1/trends", q, &reply)
	if err != nil {
		return nil, err
	}
	data := reply.Data
	if !s.valid(reply.Meta, date) || reply.Meta.SnapshotHash != m.SnapshotHash || !reply.Meta.ObservedAt.Equal(m.ObservedAt) || data.ClusterID != s.cluster || data.PolicyHash != s.policy || !data.Recomputed || len(data.Frames) != 1 {
		return nil, errAdvisoryEvidence
	}
	frame := data.Frames[0]
	if !frame.Complete || frame.ConfigVersion != s.version || frame.SnapshotHash != m.SnapshotHash || !frame.ObservedAt.Equal(m.ObservedAt) || frame.WorkloadTotal != 1 || len(frame.Workloads) != 1 {
		return nil, errAdvisoryEvidence
	}
	job := frame.Workloads[0]
	if job.Kind != "Checkpoint" || job.ID != id || job.Mapping != "Trusted" || job.ChainTableID == "" || job.TableVersion == "" || job.Causality != "Unknown" || job.WindowStart.IsZero() || !job.WindowStart.Before(job.WindowEnd) || job.WindowEnd.After(m.ServerTime) || job.ObservedP99Ms == nil || *job.ObservedP99Ms < 0 ||
		!slices.Contains([]string{"Unknown", "Observed", "NoOverlap", "NoBreach"}, job.CoOccurrence) {
		return nil, errAdvisoryEvidence
	}
	return json.Marshal(struct {
		Advisory    bool      `json:"advisory_only"`
		Snapshot    string    `json:"snapshot"`
		ObservedAt  time.Time `json:"observed_at"`
		WindowStart time.Time `json:"window_start"`
		WindowEnd   time.Time `json:"window_end"`
		Latency     float64   `json:"observed_p99_ms"`
		Overlap     string    `json:"co_occurrence"`
		Causality   string    `json:"causality"`
	}{true, m.SnapshotHash, m.ObservedAt, job.WindowStart, job.WindowEnd, *job.ObservedP99Ms, job.CoOccurrence, "Unknown"})
}
