package sre

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"go-sre-harness/internal/capability"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/placement"
	"go-sre-harness/internal/quota"
)

type deviceRecord struct {
	NodeUID, Slot, UUID, PodUID       string
	Profile, GI, CI, Instance, Layout string
	Allocation, Health                string
}

func deviceIndex(s string) bool {
	n, err := strconv.ParseUint(s, 10, 32)
	return err == nil && strconv.FormatUint(n, 10) == s
}

func parseDevice(labels map[string]string) (deviceRecord, error) {
	d := deviceRecord{
		NodeUID: labels["node_uid"], PodUID: labels["pod_uid"], Slot: labels["gpu"], UUID: strings.ToLower(labels["UUID"]),
		Profile: labels["GPU_I_PROFILE"], GI: labels["GPU_I_ID"], CI: labels["GPU_CI_ID"],
		Instance: strings.ToLower(labels["instance_uuid"]), Layout: labels["layout_generation"],
		Allocation: labels["allocation"], Health: labels["health"],
	}
	if !deviceIndex(d.Slot) || !gpuUUIDRe.MatchString(d.UUID) || !strings.HasPrefix(d.UUID, "gpu-") || len(d.UUID) == 4 || d.NodeUID == "" {
		return d, capability.NotApplied("incomplete GPU device identity")
	}
	if d.Profile != "" || d.GI != "" || d.CI != "" || d.Instance != "" || d.Layout != "" {
		if d.Profile == "" || !deviceIndex(d.GI) || !deviceIndex(d.CI) || !gpuUUIDRe.MatchString(d.Instance) || !strings.HasPrefix(d.Instance, "mig-") || len(d.Instance) == 4 || !deviceIndex(d.Layout) {
			return d, capability.NotApplied("incomplete MIG device identity or layout")
		}
	}
	if d.Health != "healthy" && d.Health != "unhealthy" {
		return d, capability.NotApplied("GPU device health unavailable")
	}
	bound := labels["pod"] != "" || d.PodUID != "" || labels["container"] != "" || labels["container_id"] != ""
	if d.Allocation != "allocated" && (d.Allocation != "free" || bound) {
		return d, capability.NotApplied("GPU allocation missing or inconsistent with workload binding")
	}
	return d, nil
}

func (d deviceRecord) identity() (string, string) {
	if d.Instance != "" {
		return d.Instance, "nvidia.com/mig-" + d.Profile
	}
	return d.UUID, "nvidia.com/gpu"
}

func deviceSampleAt(raw [2]any, evaluation time.Time) (time.Time, error) {
	s, err := sampleOf(raw)
	if err != nil || !s.T.Equal(evaluation) || math.IsNaN(s.V) || s.V > float64(evaluation.Unix()) || s.V < float64(evaluation.Add(-quota.MaxObservationAge).Unix()) {
		return time.Time{}, capability.NotApplied("stale or invalid GPU sample timestamp")
	}
	return time.UnixMilli(int64(s.V * 1000)).UTC(), nil
}

type physicalSlot struct{ node, index string }
type cardLayout struct {
	slot       physicalSlot
	generation string
}
type migLocation struct{ parent, gi, ci string }

func indexDevices(records []deviceRecord) (map[string]deviceRecord, error) {
	devices := make(map[string]deviceRecord, len(records))
	parents := make(map[string]cardLayout)
	locations := make(map[physicalSlot]string)
	instances := make(map[migLocation]string)
	for _, d := range records {
		slot := physicalSlot{d.NodeUID, d.Slot}
		if id, seen := locations[slot]; seen && id != d.UUID {
			return nil, capability.NotApplied("conflicting GPU slot identity")
		}
		locations[slot] = d.UUID
		layout := cardLayout{slot, d.Layout}
		if prior, seen := parents[d.UUID]; seen && prior != layout {
			return nil, capability.NotApplied("conflicting GPU location or layout")
		}
		parents[d.UUID] = layout
		id, _ := d.identity()
		if d.Instance != "" {
			loc := migLocation{d.UUID, d.GI, d.CI}
			if other, seen := instances[loc]; seen && other != id {
				return nil, capability.NotApplied("conflicting MIG instance identity")
			}
			instances[loc] = id
		}
		if previous, seen := devices[id]; seen && previous != d {
			return nil, capability.NotApplied("conflicting GPU device records")
		}
		devices[id] = d
	}
	return devices, nil
}

func (p promAPI) alignedIdleGPUs(ctx context.Context, quote *quota.Quote, usage map[string]placement.DeviceUsage, evaluation time.Time) (string, error) {
	if p.c == nil {
		return "", capability.NotApplied("GPU inventory source unavailable")
	}
	query := fmt.Sprintf(`timestamp(DCGM_FI_DEV_GPU_UTIL{cluster_uid=%q})`, quote.Cluster)
	m, err := p.instantResult(ctx, query, evaluation)
	if err != nil || len(m.Warnings) != 0 || m.Data.ResultType != "vector" || len(m.Data.Result) == 0 {
		return "", capability.NotApplied("GPU device inventory unavailable or incomplete")
	}
	eligible := make(map[string]string, len(quote.Nodes))
	for _, n := range quote.Nodes {
		eligible[n.Name] = n.UID
	}
	var records []deviceRecord
	hosts := map[string]string{}
	quote.ObservedAt = evaluation
	for _, row := range m.Data.Result {
		labels := row.Metric
		host, err := gpuHost(labels)
		if err != nil {
			return "", err
		}
		if labels["cluster_uid"] != quote.Cluster {
			return "", capability.NotApplied("GPU cluster identity mismatch")
		}
		for _, key := range []string{"UUID", "instance_uuid"} {
			if id := strings.ToLower(labels[key]); id != "" {
				if seen := hosts[id]; seen != "" && host != seen {
					return "", capability.NotApplied("conflicting GPU host attribution")
				}
				hosts[id] = host
			}
		}
		uid, ok := eligible[host]
		if !ok {
			continue
		}
		if labels["node_uid"] != uid {
			return "", capability.NotApplied("GPU node identity mismatch")
		}
		at, err := deviceSampleAt(row.Value, evaluation)
		if err != nil {
			return "", err
		}
		if at.Before(quote.ObservedAt) {
			quote.ObservedAt = at
		}
		d, err := parseDevice(labels)
		if err != nil {
			return "", err
		}
		records = append(records, d)
	}
	if time.Since(quote.ObservedAt) > quota.MaxObservationAge {
		return "", capability.NotApplied("stale GPU observation")
	}
	devices, err := indexDevices(records)
	if err != nil {
		return "", err
	}
	return intersectDevices(quote, usage, devices)
}

func intersectDevices(quote *quota.Quote, usage map[string]placement.DeviceUsage, devices map[string]deviceRecord) (string, error) {
	type deviceCounts struct {
		total, idle int64
		allocated   map[string]int64
	}
	counts := make(map[string]deviceCounts)
	for id, d := range devices {
		if _, resource := d.identity(); resource != quote.Device {
			delete(devices, id)
			continue
		}
		c := counts[d.NodeUID]
		c.total++
		if d.Allocation == "allocated" {
			if c.allocated == nil {
				c.allocated = make(map[string]int64)
			}
			c.allocated[d.PodUID]++
		} else if d.Health == "healthy" {
			c.idle++
		}
		counts[d.NodeUID] = c
	}
	kept := make([]quota.NodeCapacity, 0, len(quote.Nodes))
	quote.Available = 0
	for _, n := range quote.Nodes {
		c, expected := counts[n.UID], usage[n.UID]
		if c.total != expected.Allocatable {
			return "", capability.NotApplied("GPU inventory incomplete or inconsistent with Kubernetes on node %s", n.Name)
		}
		for pod, request := range expected.RequestedByPod {
			if pod == "" || c.allocated[pod] != request {
				return "", capability.NotApplied("GPU allocation inconsistent with workload on node %s", n.Name)
			}
		}
		quote.PhysicalLimit += c.idle
		n.Free = min(n.Free, c.idle) / quote.PerReplica * quote.PerReplica
		if n.Free > 0 {
			kept = append(kept, n)
			quote.Available += n.Free
		}
	}
	quote.Nodes = kept
	return cpkit.Hash(devices)
}
