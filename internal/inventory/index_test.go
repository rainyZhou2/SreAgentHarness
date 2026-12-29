package inventory

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"go-sre-harness/internal/placement"
	"go-sre-harness/internal/quota"
)

func testInventory() (v1.Node, v1.Pod, Request) {
	n := v1.Node{ObjectMeta: meta.ObjectMeta{Name: "n", UID: "n1", ResourceVersion: "n-v"}}
	n.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}
	n.Status.Allocatable = v1.ResourceList{"nvidia.com/gpu": resource.MustParse("8"), "cpu": resource.MustParse("4"), "pods": resource.MustParse("10")}
	p := v1.Pod{ObjectMeta: meta.ObjectMeta{Namespace: "ns", Name: "pod", UID: "p1", ResourceVersion: "p-v"}}
	p.Spec.Containers = []v1.Container{{Name: "c", Resources: v1.ResourceRequirements{Limits: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("2"), "cpu": resource.MustParse("500m")}}}}
	req := Request{TenantID: "t", ClusterUID: "c", TargetUID: "deploy", PoolRef: "deployment://ns/pool", PolicyRevision: "rev", Spec: *p.Spec.DeepCopy(), PerReplica: 2, Replicas: 1}
	return n, p, req
}

func TestFrozenPlacementAndDelta(t *testing.T) {
	n, p, req := testInventory()
	idx := NewIndex()
	if err := idx.Node("ADDED", &n); err != nil {
		t.Fatal(err)
	}
	check := func(pods ...v1.Pod) {
		t.Helper()
		want, we := placement.Fit(req.Spec, []v1.Node{n}, pods, req.PerReplica, req.Replicas)
		got, ge := idx.View().Fit(req)
		if !reflect.DeepEqual(want, got) || (we == nil) != (ge == nil) || errors.Is(we, quota.ErrExhausted) != errors.Is(ge, quota.ErrExhausted) {
			t.Fatalf("frozen list %v/%v indexed %v/%v", want, we, got, ge)
		}
	}
	check()
	if err := idx.Pod("ADDED", &p); err != nil {
		t.Fatal(err)
	}
	check(p)
	p.Spec.NodeName = "n"
	p.Spec.InitContainers = []v1.Container{{Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("3"), "cpu": resource.MustParse("3.2")}}}}
	p.ResourceVersion = "a"
	if err := idx.Pod("MODIFIED", &p); err != nil {
		t.Fatal(err)
	}
	check(p)
	frozen := idx.View()
	p.Status.Phase = v1.PodSucceeded
	p.ResourceVersion = "1"
	if err := idx.Pod("MODIFIED", &p); err != nil {
		t.Fatal(err)
	}
	check(p)
	if fit, err := frozen.Fit(req); err != nil || fit.Available != 2 {
		t.Fatal(fit, err)
	}
	if err := idx.Pod("DELETED", &p); err != nil {
		t.Fatal(err)
	}
	check()
	n.Status.Allocatable["nvidia.com/gpu"] = resource.MustParse("0")
	n.ResourceVersion = "nv2"
	if err := idx.Node("MODIFIED", &n); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestAmbiguousStreamRequiresRebuild(t *testing.T) {
	for _, c := range []struct{ kind, uid, version string }{{"DELETED", "", "2"}, {"MODIFIED", "p2", "3"}, {"ADDED", "p2", "22"}, {"MODIFIED", "p1", "p-v"}, {"UNKNOWN", "p1", "p-v"}} {
		n, p, req := testInventory()
		i := NewIndex()
		if err := i.Node("ADDED", &n); err != nil {
			t.Fatal(err)
		}
		if err := i.Pod("ADDED", &p); err != nil {
			t.Fatal(err)
		}
		p.UID = types.UID(c.uid)
		p.ResourceVersion = c.version
		if err := i.Pod(c.kind, &p); !errors.Is(err, ErrIncomplete) {
			t.Fatalf("event %v: %v", c, err)
		}
		if _, err := i.View().Fit(req); !errors.Is(err, ErrIncomplete) {
			t.Fatal("incomplete index allowed")
		}
	}
}

func TestFreshnessAndAuthorization(t *testing.T) {
	n, _, req := testInventory()
	now := time.Unix(1000, 0).UTC()
	idx := NewIndex()
	if err := idx.Node("ADDED", &n); err != nil {
		t.Fatal(err)
	}
	view := idx.View()
	view.NodesAt = Watermark{"nodes-v", now}
	view.PodsAt = Watermark{"p-v", now.Add(-5 * time.Second)}
	if err := view.Validate(now); err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{now.Add(-time.Second), now.Add(31 * time.Second)} {
		if !errors.Is(view.Validate(at), ErrIncomplete) {
			t.Fatal("accepted stale/future source", at)
		}
	}
	view.PodsAt.At = now.Add(-16 * time.Second)
	if !errors.Is(view.Validate(now), ErrIncomplete) {
		t.Fatal("accepted source skew")
	}
	if _, err := (Reader{TenantID: "other", ClusterUID: "c"}).Snapshot(context.Background(), req); !errors.Is(err, ErrScope) {
		t.Fatal(err)
	}
}
