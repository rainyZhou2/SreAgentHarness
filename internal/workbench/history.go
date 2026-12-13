package workbench

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
)

type HistorySource interface {
	Source
	WorkGraph(context.Context, string, string) (work.Graph, error)
}

type Frame struct {
	At         time.Time          `json:"at"`
	WorkID     string             `json:"work_id"`
	ParentID   string             `json:"parent_id,omitempty"`
	Seq        int64              `json:"seq,omitempty"`
	Kind       string             `json:"kind"`
	Ref        string             `json:"ref"`
	State      string             `json:"state,omitempty"`
	Hash       string             `json:"hash,omitempty"`
	Action     string             `json:"action,omitempty"`
	Target     string             `json:"target,omitempty"`
	CostMicros int64              `json:"cost_usd_micros,omitempty"`
	Metrics    map[string]float64 `json:"metrics,omitempty"`
}
type History struct {
	RootID string    `json:"root_id"`
	Start  time.Time `json:"start"`
	Frames []Frame   `json:"frames"`
	Digest string    `json:"digest"`
}

func Capture(ctx context.Context, src HistorySource, tenant, id string) (History, error) {
	var h History
	graph, err := src.WorkGraph(ctx, tenant, id)
	if err != nil {
		return h, err
	}
	if len(graph.Nodes) >= work.MaxGraphNodes {
		return h, work.ErrLimit
	}
	if graph.RootID != id || len(graph.Nodes) == 0 {
		return h, fmt.Errorf("timeline requires a root incident")
	}
	h.RootID = id
	var parts []work.Work
	for _, node := range graph.Nodes {
		w, err := src.GetWork(ctx, tenant, node.ID)
		if err != nil {
			return h, err
		}
		if w.ID == id {
			if w.Kind != work.KindIncident && w.Kind != work.KindAIInfra {
				return h, fmt.Errorf("timeline requires an incident")
			}
			h.Start = w.CreatedAt
		} else if w.RootID != id {
			return h, work.ErrVersionConflict
		}
		if w.TenantID != tenant || w.ID != node.ID {
			return h, work.ErrNotFound
		}
		parts = append(parts, w)
		if err := h.capturePart(ctx, src, w); err != nil {
			return h, err
		}
		if len(h.Frames) > 50000 {
			return h, work.ErrLimit
		}
	}
	if h.Start.IsZero() {
		return h, work.ErrNotFound
	}
	for _, part := range parts {
		current, err := src.GetWork(ctx, tenant, part.ID)
		if err != nil {
			return h, err
		}
		if current.LastSeq != part.LastSeq || current.Version != part.Version {
			return h, work.ErrVersionConflict
		}
	}
	fresh, err := src.WorkGraph(ctx, tenant, id)
	if err != nil {
		return h, err
	}
	if len(graph.Nodes) != len(fresh.Nodes) {
		return h, work.ErrVersionConflict
	}
	slices.SortStableFunc(h.Frames, func(a, b Frame) int {
		if n := a.At.Compare(b.At); n != 0 {
			return n
		}
		if n := cmp.Compare(a.WorkID, b.WorkID); n != 0 {
			return n
		}
		if n := cmp.Compare(a.Seq, b.Seq); n != 0 {
			return n
		}
		return cmp.Compare(a.Ref, b.Ref)
	})
	h.Digest, err = h.checksum()
	return h, err
}

func (h *History) capturePart(ctx context.Context, src Source, w work.Work) error {
	events, err := timeline(ctx, src, w)
	if err != nil {
		return err
	}
	acts, err := src.ListActions(ctx, w.TenantID, w.ID)
	if err != nil {
		return err
	}
	evals, err := src.ListOutcomes(ctx, w.TenantID, w.ID, 500)
	if err != nil {
		return err
	}
	links, err := src.ListRunLinks(ctx, w.TenantID, w.ID)
	if err != nil {
		return err
	}
	evs, err := src.ListEvidence(ctx, w.TenantID, w.ID, 1000)
	if err != nil {
		return err
	}
	if len(acts) >= 500 || len(evals) >= 500 || len(evs) >= 1000 {
		return work.ErrLimit
	}
	appendFrame := func(f Frame) {
		f.WorkID, f.ParentID = w.ID, w.ParentID
		h.Frames = append(h.Frames, f)
	}
	names := map[string][2]string{}
	for _, a := range acts {
		names[a.ID] = [2]string{a.ActionName, a.TargetRef}
		appendFrame(Frame{At: a.CreatedAt, Kind: "action.proposed", Ref: a.ID, Hash: a.IntentHash, Action: a.ActionName, Target: a.TargetRef})
	}
	for _, e := range events {
		f := Frame{At: e.OccurredAt, Kind: e.Type, Seq: e.Seq, Ref: e.ID, Hash: cpkit.HashBytes(e.Payload)}
		var p struct {
			ActionID string `json:"action_id"`
			State    string
			Status   string
			To       string
		}
		if json.Unmarshal(e.Payload, &p) == nil {
			f.State = firstNonEmpty(p.State, p.Status, p.To)
			if e.Type == "action.state_changed" {
				f.Ref = p.ActionID
				pair := names[p.ActionID]
				f.Action, f.Target = pair[0], pair[1]
			}
		}
		appendFrame(f)
	}
	for _, l := range links {
		appendFrame(Frame{At: l.CreatedAt, Kind: "run.linked", Ref: l.RunID})
		if l.FinishedAt != nil {
			appendFrame(Frame{At: *l.FinishedAt, Kind: "run.finished", Ref: l.RunID, State: l.Outcome, CostMicros: l.CostMicros})
		}
	}
	for _, ev := range evs {
		appendFrame(Frame{At: ev.CapturedAt, Kind: "evidence.captured", Ref: ev.ID, Hash: ev.ContentHash})
	}
	for _, e := range evals {
		f := Frame{At: e.EvaluatedAt, Kind: "outcome.evaluated", Ref: e.ID, State: string(e.Verdict), Hash: e.SpecHash, Metrics: map[string]float64{}}
		for _, o := range e.Objectives {
			if o.Value != nil {
				f.Metrics[o.ID] = *o.Value
			}
		}
		appendFrame(f)
	}
	return nil
}

func (h History) checksum() (string, error) {
	h.Digest = ""
	return cpkit.Hash(h)
}

func (h History) Until(elapsed time.Duration) (History, error) {
	digest, err := h.checksum()
	if err != nil || elapsed < 0 || h.RootID == "" || h.Start.IsZero() || h.Digest != digest {
		return History{}, fmt.Errorf("invalid timeline, digest or elapsed duration")
	}
	through := h.Start.Add(elapsed)
	for i, f := range h.Frames {
		if i > 0 && h.Frames[i-1].At.After(f.At) {
			return History{}, fmt.Errorf("unordered timeline")
		}
		if f.At.After(through) {
			h.Frames = h.Frames[:i]
			break
		}
	}
	h.Digest, err = h.checksum()
	return h, err
}
