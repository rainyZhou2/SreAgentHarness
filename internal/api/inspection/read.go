package inspection

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"sort"
	"time"

	"go-sre-harness/internal/artifact"
	"go-sre-harness/internal/domain"
	contracts "go-sre-harness/internal/store"
	"go-sre-harness/internal/workbench/forkinput"
)

var (
	ErrChanged    = errors.New("inspection changed")
	ErrLimit      = errors.New("inspection limit")
	ErrIncomplete = errors.New("incomplete recording")
	identifier    = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.@-]{0,127}$`)
)

func label(v string) string {
	if identifier.MatchString(v) {
		return v
	}
	if v == "" {
		return ""
	}
	return fingerprint(v)
}

func fingerprint(v string) string { return artifact.Hash([]byte(v))[:23] }

type Store interface {
	GetRun(context.Context, string, string) (domain.Run, error)
	ListSteps(context.Context, string, string) ([]domain.Step, error)
	ListModelRequests(context.Context, string, string) ([]contracts.ModelRequestView, error)
	ListApprovals(context.Context, string, string) ([]domain.ApprovalRequest, error)
	ListEvents(context.Context, string, string, int64, int) ([]domain.Event, error)
	LoadFlow(context.Context, string, string) (domain.FlowSnapshot, error)
}

type Reader struct {
	Store     Store
	Artifacts artifact.Store
}

type view struct {
	RunID   string              `json:"run_id"`
	Owner   domain.WorkRunOwner `json:"work_owner"`
	Version int64               `json:"version"`
	Steps   []step              `json:"steps"`
	Plan    *plan               `json:"plan,omitempty"`
	Partial bool                `json:"partial"`
}

type step struct {
	Seq       int64             `json:"seq"`
	Kind      domain.StepKind   `json:"kind"`
	Name      string            `json:"name"`
	Status    domain.StepStatus `json:"status"`
	Updated   time.Time         `json:"updated_at"`
	Snapshot  string            `json:"snapshot,omitempty"`
	Node      string            `json:"node,omitempty"`
	Recorded  bool              `json:"recorded"`
	Calls     []call            `json:"calls,omitempty"`
	Models    []model           `json:"models,omitempty"`
	Approvals []approval        `json:"approvals,omitempty"`
	Receipts  []receipt         `json:"receipts,omitempty"`
	Gaps      []string          `json:"gaps,omitempty"`
	ForkGap   string            `json:"fork_gap,omitempty"`
}

type approval struct {
	ID       string           `json:"id"`
	Status   string           `json:"status"`
	Risk     domain.RiskClass `json:"risk"`
	Required int              `json:"required"`
	Created  time.Time        `json:"created_at"`
	Decided  *time.Time       `json:"decided_at,omitempty"`
}

type receipt struct {
	Event string    `json:"event"`
	Seq   int64     `json:"event_seq"`
	At    time.Time `json:"at"`
}

func (r Reader) Read(ctx context.Context, tenant, id string, owner domain.WorkRunOwner, version, through int64) (any, error) {
	run, err := r.Store.GetRun(ctx, tenant, id)
	if err != nil {
		return nil, err
	}
	if run.ID != id || run.TenantID != tenant {
		return nil, domain.ErrNotFound
	}
	if err := r.checkOwner(ctx, run, owner); err != nil {
		return nil, err
	}
	if version != 0 && version != run.Version {
		return nil, ErrChanged
	}
	if run.NextStepSeq > 257 {
		return nil, ErrLimit
	}
	list := r.Store.ListSteps
	if reader, ok := r.Store.(interface {
		InspectionSteps(context.Context, string, string) ([]domain.Step, error)
	}); ok {
		list = reader.InspectionSteps
	}
	rows, err := list(ctx, tenant, id)
	if err != nil {
		return nil, err
	}
	if len(rows) > 256 {
		return nil, ErrLimit
	}
	out := view{RunID: id, Owner: owner, Version: run.Version, Steps: make([]step, 0, len(rows))}
	indices := make(map[string]int, len(rows))
	fork := forkinput.Recording{SchemaVersion: forkinput.SchemaVersion, ThroughStep: through, Calls: []forkinput.Call{}}
	previous := map[string]arguments{}
	last := int64(-1)
	var blocked string
	sort.Slice(rows, func(i, j int) bool { return rows[i].Seq < rows[j].Seq })
	for _, st := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if version > 0 && st.Seq > through {
			break
		}
		if _, dup := indices[st.ID]; dup || st.ID == "" || st.RunID != id || st.TenantID != tenant || st.Seq <= last {
			return nil, domain.ErrNotFound
		}
		if st.Seq != last+1 && !(last == -1 && st.Seq == 1) {
			blocked = "missing_step"
		}
		last = st.Seq
		indices[st.ID] = -1
		if st.Status != domain.StepSucceeded && st.Status != domain.StepFailed {
			blocked = "uncommitted_step"
			switch st.Status {
			case domain.StepUnknown, domain.StepNeedsHuman, domain.StepSkipped, domain.StepWaitingApproval, domain.StepCancelled:
				indices[st.ID] = len(out.Steps)
				out.Steps = append(out.Steps, step{Seq: st.Seq, Kind: st.Kind, Name: label(st.ExecutorName), Status: st.Status, Updated: st.UpdatedAt, Node: label(st.FlowNodeID), ForkGap: blocked})
			}
			continue
		}
		if st.Seq == through {
			fork.ThroughStatus = string(st.Status)
		}
		item := step{Seq: st.Seq, Kind: st.Kind, Name: label(st.ExecutorName), Status: st.Status, Updated: st.UpdatedAt, Node: label(st.FlowNodeID), Recorded: st.OutputRef != nil}
		if st.ContextSnapshotID != nil {
			item.Snapshot = label(*st.ContextSnapshotID)
		}
		if st.Kind == domain.StepTool {
			calls, gap := r.tools(ctx, st, previous, &item)
			if gap != "" {
				item.Gaps = append(item.Gaps, gap)
				if blocked == "" {
					blocked = gap
				}
			}
			fork.Calls = append(fork.Calls, calls...)
		}
		item.ForkGap = blocked
		indices[st.ID] = len(out.Steps)
		out.Steps = append(out.Steps, item)
	}
	if version > 0 {
		if blocked != "" || fork.Validate() != nil {
			return nil, ErrIncomplete
		}
	} else {
		if err := r.details(ctx, run, rows, indices, &out); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	current, err := r.Store.GetRun(ctx, tenant, id)
	if err != nil {
		return nil, err
	}
	if current.Version != run.Version || current.LastEventSeq != run.LastEventSeq || current.ID != id || current.TenantID != tenant {
		return nil, ErrChanged
	}
	if err := r.checkOwner(ctx, current, owner); err != nil {
		return nil, err
	}
	if version > 0 {
		return fork, nil
	}
	return out, nil
}

func (r Reader) read(ctx context.Context, tenant, ref, hash string) json.RawMessage {
	if r.Artifacts == nil || ref == "" || ctx.Err() != nil {
		return nil
	}
	raw, err := r.Artifacts.Get(ctx, tenant, ref)
	if err != nil || len(raw) > 256<<10 || hash != "" && artifact.Hash(raw) != hash || !json.Valid(raw) {
		return nil
	}
	return raw
}

func (r Reader) output(ctx context.Context, st domain.Step) json.RawMessage {
	if st.OutputRef == nil || st.OutputHash == nil || *st.OutputHash == "" {
		return nil
	}
	return r.read(ctx, st.TenantID, *st.OutputRef, *st.OutputHash)
}

func (r Reader) details(ctx context.Context, run domain.Run, rows []domain.Step, index map[string]int, out *view) error {
	tenant, id := run.TenantID, run.ID
	models, err := r.Store.ListModelRequests(ctx, tenant, id)
	if err != nil {
		return err
	}
	if len(models) > 512 {
		return ErrLimit
	}
	requests := map[string][]contracts.ModelRequestView{}
	for _, m := range models {
		requests[m.StepID] = append(requests[m.StepID], m)
	}
	for _, st := range rows {
		i := index[st.ID]
		if i >= 0 && (st.Status == domain.StepSucceeded || st.Status == domain.StepFailed) && len(requests[st.ID]) > 0 {
			if err := r.models(ctx, st, requests[st.ID], &out.Steps[i]); err != nil {
				return err
			}
		}
	}
	approvals, err := r.Store.ListApprovals(ctx, tenant, id)
	if err != nil {
		return err
	}
	if len(approvals) > 512 {
		return ErrLimit
	}
	for _, a := range approvals {
		if i, ok := index[a.StepID]; ok && i >= 0 {
			out.Steps[i].Approvals = append(out.Steps[i].Approvals, approval{label(a.ID), label(a.Status), a.RiskClass, a.RequiredApprovals, a.CreatedAt, a.DecidedAt})
		}
	}
	var cursor int64
	planBoundary := map[int]int64{}
	for page := 0; page < 8 && cursor < run.LastEventSeq; page++ {
		events, err := r.Store.ListEvents(ctx, tenant, id, cursor, 256)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			break
		}
		for _, e := range events {
			if e.TenantID != tenant || e.RunID != id || e.Seq <= cursor {
				return domain.ErrNotFound
			}
			if e.Seq != cursor+1 {
				out.Partial = true
			}
			cursor = e.Seq
			if e.StepID == nil {
				continue
			}
			i, ok := index[*e.StepID]
			if !ok || i < 0 {
				continue
			}
			switch e.Type {
			case "plan.replanned":
				var plan struct {
					Generation int `json:"generation"`
				}
				if json.Unmarshal(e.Payload, &plan) == nil && plan.Generation > 0 {
					planBoundary[plan.Generation] = out.Steps[i].Seq
				}
			case "effect.confirmed", "step.unknown", "step.succeeded", "step.failed":
				out.Steps[i].Receipts = append(out.Steps[i].Receipts, receipt{e.Type, e.Seq, e.CommittedAt})
			}
		}
	}
	if cursor < run.LastEventSeq {
		out.Partial = true
	}
	snapshot, err := r.Store.LoadFlow(ctx, tenant, id)
	if errors.Is(err, domain.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if snapshot.RunID != id {
		return domain.ErrNotFound
	}
	if snapshot.Generation > 0 {
		first, ok := planBoundary[snapshot.Generation]
		for i, st := range out.Steps {
			if !ok || st.Seq < first {
				out.Steps[i].Node = ""
			}
		}
	}
	out.Plan = projectPlan(snapshot)
	if out.Plan == nil {
		out.Partial = true
	}
	return nil
}
