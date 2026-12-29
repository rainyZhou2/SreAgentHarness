package inventory

import (
	"encoding/json"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"

	"go-sre-harness/internal/placement"
)

func BenchmarkS01Replay(b *testing.B) {
	for _, tier := range []struct{ clusters, nodes, pods int }{{50, 200, 10000}, {1, 500, 10000}, {1, 500, 50000}} {
		b.Run(fmt.Sprintf("%dx%d_nodes_%d_pods", tier.clusters, tier.nodes, tier.pods), func(b *testing.B) {
			for range b.N {
				replayInventory(b, tier.clusters, tier.nodes, tier.pods)
			}
		})
	}
}

func replayInventory(b *testing.B, clusters, nodes, pods int) {
	b.Helper()
	fleet := make([]*Index, clusters)
	n, p, req := testInventory()
	n.Status.Allocatable["pods"] = resource.MustParse("120")
	n.Status.Allocatable["cpu"] = resource.MustParse("64")
	p.Spec.Containers[0].Resources.Limits = v1.ResourceList{"cpu": resource.MustParse("100m"), "memory": resource.MustParse("64Mi")}
	nodeNames := make([]string, nodes)
	for j := range nodeNames {
		nodeNames[j] = fmt.Sprintf("worker-%04d", j)
	}
	rawNodes := make([]v1.Node, nodes)
	rawPods := make([]v1.Pod, pods)
	start := time.Now()
	for k := range fleet {
		idx := NewIndex()
		for j := range nodes {
			n.Name, n.UID = nodeNames[j], types.UID(nodeNames[j])
			rawNodes[j] = n
			if err := idx.Node("ADDED", &n); err != nil {
				b.Fatal(err)
			}
		}
		for j := range pods {
			p.Name = "workload-" + strconv.Itoa(j)
			p.UID = types.UID(p.Name)
			p.Spec.NodeName = nodeNames[j%nodes]
			p.Spec.Containers = []v1.Container{{Name: "work", Resources: v1.ResourceRequirements{Limits: v1.ResourceList{"cpu": resource.MustParse("100m"), "memory": resource.MustParse("64Mi")}}}}
			if j < nodes {
				p.Spec.Containers[0].Resources.Limits["nvidia.com/gpu"] = resource.MustParse("2")
			}
			if err := idx.Pod("ADDED", &p); err != nil {
				b.Fatal(err)
			}
			rawPods[j] = p
		}
		fleet[k] = idx
	}
	b.ReportMetric(time.Since(start).Seconds(), "cold-s")
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	b.ReportMetric(float64(stats.HeapAlloc)/(1<<20), "heap-MiB")
	var reads, updates []time.Duration
	const batches = 100
	for batch := range batches {
		idx := fleet[batch%clusters]
		t := time.Now()
		size := pods / 100
		if batch%clusters == 0 {
			size = pods / 10
		}
		for j := range size {
			changed := rawPods[j]
			changed.ResourceVersion = "rolling-" + strconv.Itoa(batch)
			if batch/clusters%2 == 0 {
				changed.Status.Phase = v1.PodSucceeded
			}
			if err := idx.Pod("MODIFIED", &changed); err != nil {
				b.Fatal(err)
			}
		}
		view := idx.View()
		view.NodesAt = Watermark{Version: "nodes", At: t}
		view.PodsAt = Watermark{Version: "pods", At: t}
		payload, err := json.Marshal(view)
		if err != nil {
			b.Fatal(err)
		}
		updates = append(updates, time.Since(t))
		t = time.Now()
		var copy View
		if err := json.Unmarshal(payload, &copy); err != nil {
			b.Fatal(err)
		}
		fit, err := copy.Fit(req)
		reads = append(reads, time.Since(t))
		if err != nil {
			b.Fatal(err)
		}
		if batch == 0 || batch == batches-1 {
			frozen := slices.Clone(rawPods)
			if batch/clusters%2 == 0 {
				for j := range size {
					frozen[j].Status.Phase = v1.PodSucceeded
				}
			}
			want, err := placement.Fit(req.Spec, rawNodes, frozen, req.PerReplica, req.Replicas)
			if err != nil || !reflect.DeepEqual(want, fit) {
				b.Fatalf("batch %d differs from frozen list: %v", batch, err)
			}
		}
	}
	runtime.KeepAlive(fleet)
	slices.Sort(reads)
	slices.Sort(updates)
	b.ReportMetric(float64(reads[98].Microseconds())/1000, "decode+fit-p99-ms")
	b.ReportMetric(float64(updates[98].Microseconds())/1000, "delta+encode-p99-ms")
}
