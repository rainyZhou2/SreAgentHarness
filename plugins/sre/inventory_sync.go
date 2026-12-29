package sre

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
	v1 "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"go-sre-harness/internal/capability"
	inv "go-sre-harness/internal/inventory"
)

type inventorySource struct {
	client      *capability.Client
	cluster     string
	limit       *rate.Limiter
	idx         *inv.Index
	nodes, pods inv.Watermark
}

func newInventorySource(c *capability.Client, cluster string) *inventorySource {
	return &inventorySource{client: c, cluster: cluster, limit: rate.NewLimiter(5, 10)}
}

func (s *inventorySource) get(ctx context.Context, path string, q url.Values, out any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.limit.Wait(ctx); err != nil {
		return err
	}
	child, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	return s.client.Get(child, path, q, out)
}

func (s *inventorySource) identity(ctx context.Context) error {
	var ns meta.PartialObjectMetadata
	if err := s.get(ctx, "/api/v1/namespaces/kube-system", nil, &ns); err != nil {
		return err
	}
	if string(ns.UID) != s.cluster {
		return inv.ErrScope
	}
	return nil
}

func (s *inventorySource) bootstrap(ctx context.Context) error {
	if err := s.identity(ctx); err != nil {
		return err
	}
	idx := inv.NewIndex()
	nodes, err := listInventory(ctx, s, "nodes", inv.MaxNodes, idx.Node)
	if err != nil {
		return err
	}
	pods, err := listInventory(ctx, s, "pods", inv.MaxPods, idx.Pod)
	if err != nil {
		return err
	}
	s.idx, s.nodes, s.pods = idx, nodes, pods
	return nil
}

func listInventory[T any](ctx context.Context, s *inventorySource, kind string, limit int, apply func(string, *T) error) (inv.Watermark, error) {
	q := url.Values{"limit": {"100"}}
	mark := inv.Watermark{At: time.Now().UTC()}
	seen := map[string]bool{}
	for {
		var page struct {
			Metadata meta.ListMeta
			Items    []T
		}
		if err := s.get(ctx, "/api/v1/"+kind, q, &page); err != nil {
			return inv.Watermark{}, err
		}
		if mark.Version == "" {
			mark.Version = page.Metadata.ResourceVersion
		}
		if mark.Version == "" || mark.Version != page.Metadata.ResourceVersion || page.Items == nil || len(page.Items) > limit {
			return inv.Watermark{}, inv.ErrIncomplete
		}
		limit -= len(page.Items)
		for j := range page.Items {
			if err := apply("ADDED", &page.Items[j]); err != nil {
				return inv.Watermark{}, err
			}
		}
		next := page.Metadata.Continue
		if next == "" {
			if n := page.Metadata.RemainingItemCount; n != nil && *n != 0 {
				return inv.Watermark{}, inv.ErrIncomplete
			}
			return mark, nil
		}
		if seen[next] || len(page.Items) == 0 || limit == 0 {
			return inv.Watermark{}, inv.ErrIncomplete
		}
		seen[next] = true
		q.Set("continue", next)
	}
}

type watchItem struct {
	Type    string
	Object  json.RawMessage
	version string
}

func (s *inventorySource) watch(ctx context.Context, kind, rv string, seconds int) ([]watchItem, error) {
	q := url.Values{"watch": {"true"}, "allowWatchBookmarks": {"true"}, "resourceVersion": {rv}, "timeoutSeconds": {strconv.Itoa(seconds)}}
	var raw json.RawMessage
	if err := s.get(ctx, "/api/v1/"+kind, q, &raw); err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var batch []watchItem
	for {
		var e watchItem
		if err := decoder.Decode(&e); errors.Is(err, io.EOF) {
			return batch, nil
		} else if err != nil {
			return nil, inv.ErrIncomplete
		}
		switch e.Type {
		case "ADDED", "MODIFIED", "DELETED", "BOOKMARK":
		default:
			return nil, inv.ErrIncomplete
		}
		var id struct {
			Metadata struct{ ResourceVersion string }
		}
		if len(batch) >= 8192 || json.Unmarshal(e.Object, &id) != nil || id.Metadata.ResourceVersion == "" {
			return nil, inv.ErrIncomplete
		}
		e.version = id.Metadata.ResourceVersion
		batch = append(batch, e)
	}
}

// Crossing the consistent LIST watermark requires the same opaque token or
// a shared event with a second watch started at the barrier.
func (s *inventorySource) catchUp(ctx context.Context, kind string, old inv.Watermark) ([]watchItem, inv.Watermark, error) {
	var probe struct {
		Metadata meta.ListMeta
		Items    []json.RawMessage
	}
	at := time.Now().UTC()
	if err := s.get(ctx, "/api/v1/"+kind, url.Values{"limit": {"1"}}, &probe); err != nil {
		return nil, old, err
	}
	rv := probe.Metadata.ResourceVersion
	if rv == "" || old.Version == "" || probe.Items == nil || len(probe.Items) > 1 {
		return nil, old, inv.ErrIncomplete
	}
	var stream, tail []watchItem
	g, child := errgroup.WithContext(ctx)
	seconds := 2
	if rv != old.Version {
		seconds = 10
	}
	g.Go(func() error { var err error; stream, err = s.watch(child, kind, old.Version, seconds); return err })
	if rv != old.Version {
		g.Go(func() error { var err error; tail, err = s.watch(child, kind, rv, seconds); return err })
	}
	if err := g.Wait(); err != nil {
		return nil, old, err
	}
	crossed := rv == old.Version
	versions := map[string]bool{rv: true}
	for _, item := range tail {
		versions[item.version] = true
	}
	for _, item := range stream {
		crossed = crossed || versions[item.version]
		old.Version = item.version
	}
	if !crossed {
		return nil, old, inv.ErrIncomplete
	}
	old.At = at
	return stream, old, nil
}

func applyWatch[T any](events []watchItem, apply func(string, *T) error) error {
	for _, e := range events {
		if e.Type == "BOOKMARK" {
			continue
		}
		var obj T
		if json.Unmarshal(e.Object, &obj) != nil {
			return inv.ErrIncomplete
		}
		if err := apply(e.Type, &obj); err != nil {
			return err
		}
	}
	return nil
}

func (s *inventorySource) advance(ctx context.Context) (inv.View, error) {
	if err := s.identity(ctx); err != nil {
		return inv.View{}, err
	}
	if s.idx == nil {
		return inv.View{}, inv.ErrIncomplete
	}
	var nodes, pods []watchItem
	var n, p inv.Watermark
	g, child := errgroup.WithContext(ctx)
	g.Go(func() error { var err error; nodes, n, err = s.catchUp(child, "nodes", s.nodes); return err })
	g.Go(func() error { var err error; pods, p, err = s.catchUp(child, "pods", s.pods); return err })
	if err := g.Wait(); err != nil {
		return inv.View{}, err
	}
	if err := applyWatch[v1.Node](nodes, s.idx.Node); err != nil {
		return inv.View{}, err
	}
	if err := applyWatch[v1.Pod](pods, s.idx.Pod); err != nil {
		return inv.View{}, err
	}
	elapsed := n.At.Sub(s.nodes.At)
	s.nodes, s.pods = n, p
	view := s.idx.View()
	view.LoadUnits = inv.LoadUnits(s.idx.ObjectCount(), len(nodes)+len(pods), elapsed)
	view.NodesAt, view.PodsAt = n, p
	return view, view.Validate(time.Now().UTC())
}

func inventoryRetry(err error, failures int) time.Duration {
	delay := time.Second * time.Duration(1<<min(failures, 5))
	delay = min(30*time.Second, delay/2+time.Duration(rand.Int64N(int64(delay/2))))
	var status *capability.StatusError
	if errors.As(err, &status) && status.Code == http.StatusTooManyRequests {
		if sec, e := strconv.ParseUint(status.RetryAfter, 10, 32); e == nil {
			return max(delay, time.Duration(sec)*time.Second)
		}
		if until, e := http.ParseTime(status.RetryAfter); e == nil {
			return max(delay, time.Until(until))
		}
	}
	return delay
}

func inventoryCause(err error) string {
	var status *capability.StatusError
	switch {
	case errors.As(err, &status):
		return fmt.Sprintf("http_%d", status.Code)
	case errors.Is(err, inv.ErrScope):
		return "cluster_identity"
	case errors.Is(err, inv.ErrIncomplete):
		return "incomplete"
	case errors.Is(err, inv.ErrFenced):
		return "owner_fenced"
	default:
		return "unavailable"
	}
}
