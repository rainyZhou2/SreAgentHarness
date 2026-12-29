package localstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go-sre-harness/internal/domain"
	"go-sre-harness/internal/flow"
)

// ClaimStep is the local equivalent of the PostgreSQL claim transaction. The
// store mutex is the row lock; there is one process, so leases only guard
// against duplicate workers inside it and against stale attempts after a
// restart.
func (s *Store) ClaimStep(ctx context.Context, runID, workerID string, ttl time.Duration) (domain.Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return domain.Lease{}, err
	}
	var lease domain.Lease
	var claimErr error
	err := s.withStateTxLocked(ctx, func() error {
		lease, claimErr = s.claimStepLocked(ctx, runID, workerID, ttl)
		// Recovery, desired-state settlement and approval parking can change
		// state even when no Step is runnable. Those changes must commit.
		if errors.Is(claimErr, domain.ErrNoRunnableStep) {
			return nil
		}
		return claimErr
	})
	if err != nil {
		return domain.Lease{}, err
	}
	return lease, claimErr
}

func (s *Store) stopAtStepBudgetLocked(r *domain.Run, additional int) bool {
	p, ok := s.profiles[profileKey(r.TenantID, r.ProfileID, r.ProfileVersion)]
	if !ok {
		return false
	}
	var spec struct {
		MaxSteps int64 `json:"max_steps"`
	}
	// Local sequences start at zero. Forks retain the original cursor.
	if json.Unmarshal(p.Spec, &spec) != nil || spec.MaxSteps < 0 {
		s.failRunLocked(r, "invalid profile step budget")
		return true
	}
	if spec.MaxSteps > 0 && r.NextStepSeq > spec.MaxSteps-int64(additional) {
		s.failRunLocked(r, "step budget exhausted")
		return true
	}
	return false
}

func (s *Store) claimStepLocked(ctx context.Context, runID, workerID string, ttl time.Duration) (domain.Lease, error) {
	r, ok := s.runs[runID]
	if !ok {
		return domain.Lease{}, domain.ErrNotFound
	}
	if r.Status == domain.RunRunning && r.LeaseUntil != nil && r.LeaseUntil.After(now()) {
		return domain.Lease{}, domain.ErrLeaseHeld
	}
	if r.Status == domain.RunRunning {
		s.recoverExpiredLocked(&r)
		r = s.runs[runID]
	}
	if r.Status != domain.RunQueued && !(r.Status == domain.RunWaitingChildren && s.flowChildrenReadyLocked(runID)) {
		return domain.Lease{}, domain.ErrNoRunnableStep
	}
	if r.DesiredState == domain.DesiredPaused {
		r.Status = domain.RunPaused
		r.Version++
		s.saveRun(r)
		return domain.Lease{}, domain.ErrNoRunnableStep
	}
	if r.DesiredState == domain.DesiredCancelled {
		r.Status = domain.RunCancelled
		r.Version++
		s.saveRun(r)
		return domain.Lease{}, domain.ErrNoRunnableStep
	}
	if r.NotBefore != nil && r.NotBefore.After(now()) {
		return domain.Lease{}, domain.ErrNoRunnableStep
	}
	// Also cover steps queued before upgrade and command-driven resumes.
	if s.stopAtStepBudgetLocked(&r, 0) {
		return domain.Lease{}, domain.ErrNoRunnableStep
	}
	workOwned, workID, err := domain.ResolveRunWorkContext(r, func(id string) (domain.Run, error) {
		parent, ok := s.runs[id]
		if !ok {
			var err error
			parent, ok, err = readObject[domain.Run](ctx, s.db, "run", id)
			if err != nil {
				return domain.Run{}, err
			}
		}
		if !ok || parent.TenantID != r.TenantID {
			return domain.Run{}, domain.ErrNotFound
		}
		return parent, nil
	})
	if err != nil {
		return domain.Lease{}, err
	}

	steps := sortedSteps(s.steps, runID)
	var target *domain.Step
	for i := range steps {
		st := &steps[i]
		switch st.Status {
		case domain.StepPending:
			target = st
		case domain.StepRetryWait:
			if st.NextAttemptAt == nil || !st.NextAttemptAt.After(now()) {
				target = st
			}
		case domain.StepWaitingChildren:
			if s.flowChildrenReadyLocked(runID) {
				st.Status = domain.StepPending
				s.saveStep(*st)
				target = st
			}
		case domain.StepWaitingApproval:
			r.Status = domain.RunWaitingApproval
			s.saveRun(r)
			return domain.Lease{}, domain.ErrNoRunnableStep
		}
		if target != nil {
			break
		}
	}
	if target == nil {
		return domain.Lease{}, domain.ErrNoRunnableStep
	}

	var intent *domain.ActionIntent
	if target.Kind == domain.StepTool || target.Kind == domain.StepFlow || target.Kind == domain.StepPlanReview {
		if id := s.intentStep[target.ID]; id != "" {
			in := s.intents[id]
			intent = &in
		}
		if target.Kind == domain.StepTool && intent == nil {
			return domain.Lease{}, fmt.Errorf("tool step without action intent")
		}
		if target.Kind == domain.StepPlanReview && intent == nil {
			return domain.Lease{}, fmt.Errorf("plan review step without action intent")
		}
	}
	if intent != nil {
		ok, err := s.consumeGrantLocked(*target, *intent)
		if err != nil {
			return domain.Lease{}, err
		}
		if !ok {
			target.Status = domain.StepWaitingApproval
			s.saveStep(*target)
			r.Status = domain.RunWaitingApproval
			s.saveRun(r)
			return domain.Lease{}, domain.ErrNoRunnableStep
		}
	}

	key := domain.StepEffectKey(r.TenantID, r.ID, target.ID, target.InputHash, intent)
	// A retry must reuse the key already sent by an older binary.
	if target.CurrentAttempt > 0 {
		prior, err := s.previousAttempt(ctx, *target)
		if err != nil {
			return domain.Lease{}, err
		}
		key = prior.IdempotencyKey
	}
	attemptID := newID()
	snapshotID := newID()
	storeEntry(s.buf, s.snapshots, snapshotID, r.ID)
	r.FenceToken++
	until := now().Add(ttl)
	r.LeaseOwner, r.LeaseUntil, r.NotBefore = &workerID, &until, nil
	r.Status = domain.RunRunning
	r.Version++
	readyAt := domain.StepReadyAt(*target)
	target.Status = domain.StepRunning
	target.CurrentAttempt++
	target.UpdatedAt = now()
	att := attempt{ID: attemptID, RunID: r.ID, StepID: target.ID, AttemptNo: target.CurrentAttempt,
		WorkerID: workerID, FenceToken: r.FenceToken, Status: "RUNNING", IdempotencyKey: key,
		SnapshotID: snapshotID, StartedAt: now()}
	s.saveRun(r)
	s.saveStep(*target)
	storeEntry(s.buf, s.attempts, attemptID, att)
	s.put("attempt", attemptID, r.ID, int64(target.CurrentAttempt), att)
	s.appendEvent(r.TenantID, r.ID, target.ID, attemptID, "step.started", "worker", workerID, map[string]any{
		"seq": target.Seq, "kind": target.Kind})
	subject := "run:" + r.ID
	if workID != "" {
		subject = "work:" + workID
	}
	environment := ""
	if intent != nil {
		environment = intent.Environment
	}
	return domain.Lease{WorkOwned: workOwned, WorkID: workID, Subject: subject, Environment: environment,
		TenantID: r.TenantID, RunID: r.ID, StepID: target.ID, StepSeq: target.Seq,
		AttemptID: attemptID, AttemptNo: target.CurrentAttempt, WorkerID: workerID, FenceToken: r.FenceToken,
		Kind: target.Kind, ExecutorName: target.ExecutorName, FlowNodeID: target.FlowNodeID,
		InputRef: target.InputRef, InputHash: target.InputHash, GoalRef: r.GoalRef,
		ContextSnapshotID: snapshotID, IdempotencyKey: att.IdempotencyKey, Deadline: until,
		Intent: intent, ProfileID: r.ProfileID, ProfileVersion: r.ProfileVersion,
		ParentRunID: deref(r.ParentRunID), ParentStepID: deref(r.ParentStepID), FlowDepth: r.FlowDepth,
		ReadyAt: readyAt}, nil
}

func (s *Store) recoverExpiredLocked(r *domain.Run) {
	var lost *attempt
	for id, a := range s.attempts {
		if a.RunID == r.ID && a.Status == "RUNNING" {
			a.Status = "LOST"
			end := now()
			a.EndedAt = &end
			a.ErrorCode = "LEASE_EXPIRED"
			removeEntry(s.buf, s.attempts, id)
			s.put("attempt", id, r.ID, int64(a.AttemptNo), a)
			if a.SnapshotID != "" {
				removeEntry(s.buf, s.snapshots, a.SnapshotID)
			}
			cp := a
			lost = &cp
		}
	}
	r.LeaseOwner, r.LeaseUntil = nil, nil
	if lost == nil {
		r.Status = domain.RunQueued
		r.Version++
		s.saveRun(*r)
		s.appendEvent(r.TenantID, r.ID, "", "", "lease.expired", "system", "", nil)
		return
	}
	s.appendEvent(r.TenantID, r.ID, lost.StepID, lost.ID, "attempt.lost", "system", "",
		map[string]any{"attempt_no": lost.AttemptNo})
	st := s.steps[lost.StepID]
	// A worker that vanished after dispatching a side-effecting call may or
	// may not have applied it. Never retry silently: park the run for a human
	// resolution.
	if st.Kind == domain.StepTool {
		e, ok := s.effects[lost.IdempotencyKey]
		if ok && (e.State == "DISPATCHED" || e.State == "UNKNOWN") {
			if e.belongsTo(r.TenantID, *lost) {
				e.State = "UNKNOWN"
				e.LastCheckAt = now()
				s.saveEffect(e)
			}
			st.Status = domain.StepUnknown
			st.StatusReason = strptr("worker lost after dispatching a side-effecting tool")
			s.saveStep(st)
			r.Status = domain.RunNeedsHuman
			r.Version++
			s.saveRun(*r)
			s.appendEvent(r.TenantID, r.ID, st.ID, lost.ID, "step.unknown", "system", "",
				map[string]string{"reason": "worker lost after dispatching a side-effecting tool"})
			return
		}
	}
	if lost.AttemptNo >= 3 {
		st.Status = domain.StepFailed
		s.saveStep(st)
		s.failRunLocked(r, "attempts exhausted after lost leases")
		return
	}
	st.Status = domain.StepPending
	s.saveStep(st)
	r.Status = domain.RunQueued
	r.Version++
	s.saveRun(*r)
}

func (s *Store) consumeGrantLocked(st domain.Step, in domain.ActionIntent) (bool, error) {
	var reqID string
	for _, a := range s.approvals {
		if a.IntentID == in.ID {
			reqID = a.Request.ID
			break
		}
	}
	if reqID == "" {
		return true, nil
	} // intent never required approval
	a := s.approvals[reqID]
	if a.Request.Status == "APPROVED" {
		for id, g := range s.grants {
			if g.ApprovalID == reqID && g.ActionHash == in.ActionHash && g.ExpiresAt.After(now()) && g.UsedCount < g.MaxUses {
				g.UsedCount++
				g.ConsumedByAttempt = st.ID
				s.saveGrant(g)
				a.Request.Status = "CONSUMED"
				s.saveApproval(a)
				s.appendEvent(a.TenantID, a.RunID, st.ID, "", "approval.consumed", "system", "",
					map[string]string{"approval_request_id": reqID, "grant": id})
				return true, nil
			}
		}
	}
	if a.Request.Status == "CONSUMED" {
		for _, g := range s.grants {
			if g.ApprovalID == reqID && g.UsedCount >= 1 {
				return true, nil
			}
		}
	}
	return false, nil
}

// leasedRunLocked checks the same live ownership contract as the PostgreSQL
// store. A fence alone does not authorize writes after lease expiry, nor may
// an expired holder revive its own lease before recovery notices it.
func (s *Store) leasedRunLocked(lease domain.Lease) (domain.Run, error) {
	r, ok := s.runs[lease.RunID]
	if !ok || r.TenantID != lease.TenantID || r.Status != domain.RunRunning ||
		r.FenceToken != lease.FenceToken || r.LeaseOwner == nil ||
		*r.LeaseOwner != lease.WorkerID || r.LeaseUntil == nil || !r.LeaseUntil.After(now()) {
		return domain.Run{}, domain.ErrLeaseLost
	}
	a, ok := s.attempts[lease.AttemptID]
	if !ok || a.Status != "RUNNING" || !a.matches(lease) {
		return domain.Run{}, domain.ErrLeaseLost
	}
	return r, nil
}
func (a attempt) matches(l domain.Lease) bool {
	return a.RunID == l.RunID && a.StepID == l.StepID && a.FenceToken == l.FenceToken && a.WorkerID == l.WorkerID && a.AttemptNo == l.AttemptNo && a.SnapshotID == l.ContextSnapshotID && a.IdempotencyKey == l.IdempotencyKey
}
func (s *Store) RenewLease(ctx context.Context, lease domain.Lease, ttl time.Duration) (domain.DesiredState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.leasedRunLocked(lease)
	if err != nil {
		return "", err
	}
	u := now().Add(ttl)
	r.LeaseUntil = &u
	// A heartbeat changes only this Run and emits no events. Keep the
	// candidate private until its SQLite transaction commits, rather than
	// snapshotting all historical state on every renewal.
	data, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	buf := newStateBuf()
	buf.puts[objectKey("run", r.ID)] = putOp{kind: "run", id: r.ID, data: data}
	s.buf = buf
	if err := s.commitBufferLocked(ctx, buf); err != nil {
		return "", err
	}
	s.runs[r.ID] = r
	return r.DesiredState, nil
}

func (s *Store) CommitSuccess(ctx context.Context, lease domain.Lease, res domain.StepSuccess) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error { return s.commitSuccessLocked(ctx, lease, res) })
}

func (s *Store) commitSuccessLocked(ctx context.Context, lease domain.Lease, res domain.StepSuccess) error {
	r, err := s.leasedRunLocked(lease)
	if err != nil {
		return err
	}
	if res.SideEffect && s.commitGuard != nil {
		s.buf.check = func(ctx context.Context, tx *sql.Tx) error {
			return s.commitGuard.CheckCommit(ctx, tx, lease, res.SecurityDecisionID, lockedApprovalReader{s, lease.StepID})
		}
	}
	att := s.attempts[lease.AttemptID]
	// Validate every KV write before touching the attempt, snapshot, or effect
	// ledger. Simulate versions in order so duplicate keys obey the same CAS
	// semantics as the eventual writes, without leaving a partial commit.
	versions := make(map[string]int64, len(res.KVWrites))
	for _, w := range res.KVWrites {
		if w.Key.Scope != "run" || w.Key.OwnerID != r.ID || w.Key.TenantID != r.TenantID {
			return errors.New("step commits may only write run-private KV")
		}
		key := kvKey(w.Key)
		version, seen := versions[key]
		if !seen {
			version = s.kv[key].Version
		}
		if w.ExpectedVersion != nil && *w.ExpectedVersion != version {
			return domain.ErrVersionConflict
		}
		versions[key] = version + 1
	}
	removeEntry(s.buf, s.snapshots, lease.ContextSnapshotID)
	end := now()
	att.Status, att.EndedAt = "SUCCEEDED", &end
	removeEntry(s.buf, s.attempts, att.ID)
	s.put("attempt", att.ID, r.ID, int64(att.AttemptNo), att)

	st := s.steps[lease.StepID]
	st.Status = domain.StepSucceeded
	if res.Wait == domain.WaitChildren {
		st.Status = domain.StepWaitingChildren
	}
	if res.Wait == domain.WaitInput {
		st.Status = domain.StepWaitingInput
	}
	if res.OutputRef != "" {
		st.OutputRef = &res.OutputRef
	}
	if res.OutputHash != "" {
		st.OutputHash = &res.OutputHash
	}
	st.UpdatedAt = now()
	s.saveStep(st)
	if res.SideEffect {
		eff, ok := s.effects[lease.IdempotencyKey]
		if !ok || !eff.belongsTo(r.TenantID, att) {
			return domain.ErrUnknownEffect
		}
		switch eff.State {
		case "CONFIRMED":
			if eff.ResultRef != res.OutputRef {
				return domain.ErrUnknownEffect
			}
		case "DISPATCHED":
			eff.State, eff.ResultRef, eff.LastCheckAt = "CONFIRMED", res.OutputRef, now()
			s.saveEffect(eff)
		default:
			return domain.ErrUnknownEffect
		}
	}
	for _, w := range res.KVWrites {
		cur := s.kv[kvKey(w.Key)]
		v := cur.Version + 1
		cur.Key, cur.Data, cur.SchemaID, cur.Version, cur.Deleted = w.Key, append([]byte(nil), w.Data...), w.SchemaID, v, w.Delete
		if w.TTL > 0 {
			t := now().Add(w.TTL)
			cur.ExpiresAt = &t
		}
		s.saveKV(cur)
	}
	for i, th := range res.Thoughts {
		s.put("thought", newID(), st.ID, int64(i+1), map[string]any{"step_id": st.ID, "thought": th})
	}
	for i, cap := range res.Capabilities {
		s.put("capability", newID(), st.ID, int64(i+1), map[string]any{"step_id": st.ID, "ref": cap})
	}
	for _, h := range res.MemoryHits {
		rec := memoryHitRec{MemoryID: h.MemoryID, Version: h.Version, Score: h.Score, Rank: h.Rank, StepSeq: st.Seq}
		storeEntry(s.buf, s.memHits, st.ID, append(s.memHits[st.ID], rec))
		s.put("memhit", newID(), st.ID, int64(len(s.memHits[st.ID])),
			map[string]any{"step_id": st.ID, "hit": rec})
	}
	if res.Compaction != nil {
		rec := compactRec{StepID: st.ID, RunID: r.ID, Seq: st.Seq, Compaction: *res.Compaction, CreatedAt: now()}
		storeEntry(s.buf, s.compactions, st.ID, rec)
		s.put("compact", st.ID, r.ID, st.Seq, rec)
		r.CompactionEpoch++
		s.appendEvent(r.TenantID, r.ID, st.ID, att.ID, "context.compacted", "worker", lease.WorkerID,
			map[string]any{"compaction_epoch": r.CompactionEpoch,
				"compacted_before": res.Compaction.CompactedBefore, "summary_ref": res.Compaction.SummaryRef})
	}
	s.appendEvent(r.TenantID, r.ID, st.ID, att.ID, "step.succeeded", "worker", lease.WorkerID, res.Summary)
	for _, e := range res.Events {
		if e.Type != "" {
			s.appendEvent(r.TenantID, r.ID, st.ID, att.ID, e.Type, "system", "", e.Payload)
		}
	}
	if !res.Complete && res.Wait == domain.WaitNone && len(res.Plan) > 0 && s.stopAtStepBudgetLocked(&r, len(res.Plan)) {
		return nil
	}
	if res.Flow != nil {
		if err := s.applyFlowLocked(ctx, &r, lease, res.Flow); err != nil {
			return err
		}
	}
	r.LeaseOwner, r.LeaseUntil = nil, nil
	r.Version++
	if res.CheckpointRef != "" {
		s.createCheckpointLocked(r, lease, res)
	}
	if res.Complete {
		r.Status = domain.RunCompleted
		r.ResultRef = &res.ResultRef
		s.appendEvent(r.TenantID, r.ID, "", "", "run.completed", "system", "", map[string]string{"result_ref": res.ResultRef})
		s.finishParentLocked(r, "SUCCEEDED", res.ResultRef, "")
		s.finalizeTurnLocked(r)
	} else if res.Wait != domain.WaitNone {
		if res.Wait == domain.WaitChildren {
			r.Status = domain.RunWaitingChildren
		}
		if res.Wait == domain.WaitInput {
			r.Status = domain.RunWaitingInput
		}
		s.appendEvent(r.TenantID, r.ID, st.ID, "", "flow."+string(res.Wait), "system", "", map[string]string{"flow_node": lease.FlowNodeID})
	} else {
		r.Status = domain.RunQueued
		waitingApproval, waitingChildren, waitingInput := false, false, false
		for _, p := range res.Plan {
			if _, err := s.insertStepLocked(&r, p); err != nil {
				return err
			}
			switch p.Status {
			case domain.StepWaitingApproval:
				waitingApproval = true
			case domain.StepWaitingChildren:
				waitingChildren = true
			case domain.StepWaitingInput:
				waitingInput = true
			}
		}
		switch {
		case waitingApproval:
			r.Status = domain.RunWaitingApproval
		case waitingChildren:
			r.Status = domain.RunWaitingChildren
		case waitingInput:
			r.Status = domain.RunWaitingInput
		}
	}
	// Pause/cancel requests made while the step was executing settle now that
	// the lease is released. A completed run is never retroactively cancelled.
	if !res.Complete {
		switch r.DesiredState {
		case domain.DesiredCancelled:
			s.cancelRunLocked(&r, "system", "", "cancel requested")
			return nil
		case domain.DesiredPaused:
			if r.Status == domain.RunQueued || r.Status == domain.RunWaitingApproval ||
				r.Status == domain.RunWaitingInput || r.Status == domain.RunWaitingChildren {
				r.Status = domain.RunPaused
				s.appendEvent(r.TenantID, r.ID, "", "", "run.paused", "system", "", nil)
			}
		}
	}
	s.saveRun(r)
	return nil
}

func (s *Store) CommitFailure(ctx context.Context, lease domain.Lease, f domain.StepFailure) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error { return s.commitFailureLocked(ctx, lease, f) })
}

func (s *Store) commitFailureLocked(ctx context.Context, lease domain.Lease, f domain.StepFailure) error {
	r, err := s.leasedRunLocked(lease)
	if err != nil {
		return err
	}
	att := s.attempts[lease.AttemptID]
	removeEntry(s.buf, s.snapshots, lease.ContextSnapshotID)
	class := f.Class
	if class == domain.FailRetryable && lease.AttemptNo >= 3 {
		class = domain.FailPermanent
		f.Message = "attempts exhausted: " + f.Message
	}
	end := now()
	att.Status, att.EndedAt, att.ErrorCode, att.ErrorMessage = "FAILED", &end, f.Code, f.Message
	if f.TimedOut {
		att.Status = "TIMED_OUT"
	}
	removeEntry(s.buf, s.attempts, att.ID)
	s.put("attempt", att.ID, r.ID, int64(att.AttemptNo), att)
	st := s.steps[lease.StepID]
	st.UpdatedAt = now()
	r.LeaseOwner, r.LeaseUntil = nil, nil
	r.Version++
	switch class {
	case domain.FailRetryable:
		st.Status = domain.StepRetryWait
		next := now().Add(max(f.RetryAfter, 500*time.Millisecond*time.Duration(1<<(lease.AttemptNo-1))))
		st.NextAttemptAt = &next
		s.saveStep(st)
		r.Status = domain.RunQueued
		r.NotBefore = &next
		if e, ok := s.effects[lease.IdempotencyKey]; ok && e.belongsTo(r.TenantID, att) && e.State != "CONFIRMED" {
			e.State, e.LastCheckAt = "PREPARED", now()
			s.saveEffect(e)
		}
		s.appendEvent(r.TenantID, r.ID, st.ID, att.ID, "step.retry_scheduled", "worker", lease.WorkerID,
			map[string]any{"not_before": next, "error_code": f.Code})
	case domain.FailCancelled:
		st.Status = domain.StepCancelled
		s.saveStep(st)
		s.cancelRunLocked(&r, "worker", lease.WorkerID, "cancelled during execution")
		return nil
	case domain.FailUnknownEffect:
		st.Status = domain.StepUnknown
		s.saveStep(st)
		if e, ok := s.effects[lease.IdempotencyKey]; ok && e.belongsTo(r.TenantID, att) && e.State != "CONFIRMED" {
			e.State, e.LastCheckAt = "UNKNOWN", now()
			s.saveEffect(e)
		}
		r.Status = domain.RunNeedsHuman
		r.FailureReason = &f.Message
		s.saveRun(r)
		s.appendEvent(r.TenantID, r.ID, st.ID, att.ID, "step.unknown", "worker", lease.WorkerID,
			map[string]string{"error_code": f.Code, "message": f.Message})
		return nil
	default:
		st.Status = domain.StepFailed
		s.saveStep(st)
		s.failRunLocked(&r, f.Code+": "+f.Message)
		return nil
	}
	s.saveRun(r)
	return nil
}

func (s *Store) PrepareEffect(ctx context.Context, lease domain.Lease, target string) (domain.EffectState, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var state domain.EffectState
	var ref string
	err := s.withStateTxLocked(ctx, func() error {
		var err error
		state, ref, err = s.prepareEffectLocked(ctx, lease, target)
		return err
	})
	if err != nil {
		return "", "", err
	}
	return state, ref, nil
}

func (s *Store) prepareEffectLocked(ctx context.Context, lease domain.Lease, target string) (domain.EffectState, string, error) {
	if _, err := s.leasedRunLocked(lease); err != nil {
		return "", "", err
	}
	e, ok := s.effects[lease.IdempotencyKey]
	if ok && !e.matches(lease, target) {
		return "", "", domain.ErrUnknownEffect
	}
	if !ok {
		e = effectRec{TenantID: lease.TenantID, RunID: lease.RunID, StepID: lease.StepID, Target: target, Key: lease.IdempotencyKey, State: "PREPARED", LastCheckAt: now()}
	}
	switch e.State {
	case "PREPARED":
		e.State = "DISPATCHED"
		e.LastCheckAt = now()
		s.saveEffect(e)
		return domain.EffectDispatched, "", nil
	case "CONFIRMED":
		return domain.EffectConfirmed, e.ResultRef, nil
	case "DISPATCHED", "UNKNOWN":
		// The previous attempt may have reached the target. The kernel turns
		// this into UNKNOWN instead of calling the tool twice.
		return "", "", domain.ErrUnknownEffect
	default:
		return "", "", domain.ErrUnknownEffect
	}
}

// RecordEffectResult confirms a dispatched side effect ahead of the step
// commit, so a lost commit is retried by reusing the result (see store/pg).
func (s *Store) RecordEffectResult(ctx context.Context, lease domain.Lease, target, resultRef string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.withStateTxLocked(ctx, func() error { return s.recordEffectResultLocked(ctx, lease, target, resultRef) })
}

func (s *Store) recordEffectResultLocked(ctx context.Context, lease domain.Lease, target, resultRef string) error {
	r, err := s.leasedRunLocked(lease)
	if err != nil {
		return err
	}
	e, ok := s.effects[lease.IdempotencyKey]
	if !ok || e.State != "DISPATCHED" || !e.matches(lease, target) {
		return fmt.Errorf("effect %s is not awaiting a result", lease.IdempotencyKey)
	}
	e.State, e.ResultRef, e.LastCheckAt = "CONFIRMED", resultRef, now()
	s.saveEffect(e)
	s.appendEvent(r.TenantID, r.ID, lease.StepID, lease.AttemptID, "effect.confirmed", "worker", lease.WorkerID,
		map[string]string{"target": target, "result_ref": resultRef})
	return nil
}

// AttemptStatus reports the lease's attempt status while it carries the
// lease's fence (see store/pg).
func (s *Store) AttemptStatus(ctx context.Context, lease domain.Lease) (domain.AttemptStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureRunLocked(ctx, lease.RunID); err != nil {
		return "", err
	}
	if r, ok := s.runs[lease.RunID]; !ok || r.TenantID != lease.TenantID {
		return "", domain.ErrNotFound
	}
	var data []byte
	err := s.db.QueryRowContext(ctx, "SELECT data FROM objects WHERE kind='attempt' AND parent=? AND id=?", lease.RunID, lease.AttemptID).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return "", domain.ErrNotFound
	}
	if err != nil {
		return "", err
	}
	var a attempt
	if err := json.Unmarshal(data, &a); err != nil {
		return "", err
	}
	if a.ID != lease.AttemptID || !a.matches(lease) {
		return "", domain.ErrNotFound
	}
	return domain.AttemptStatus(a.Status), nil
}

func (s *Store) History(ctx context.Context, tenantID, runID string, beforeSeq int64) ([]domain.Step, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.historyLocked(ctx, tenantID, runID, beforeSeq, map[string]bool{})
}

func (s *Store) historyLocked(ctx context.Context, tenantID, runID string, beforeSeq int64, seen map[string]bool) ([]domain.Step, error) {
	if seen[runID] {
		return nil, nil
	}
	seen[runID] = true
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return nil, err
	}
	r, ok := s.runs[runID]
	if !ok || (tenantID != "" && r.TenantID != tenantID) {
		return nil, domain.ErrNotFound
	}
	currentSteps := sortedSteps(s.steps, runID)
	var prefix []domain.Step
	if r.ForkedFrom != nil {
		cp, ok := s.checkpoints[*r.ForkedFrom]
		if !ok {
			var err error
			cp, ok, err = readObject[checkpointRec](ctx, s.db, "checkpoint", *r.ForkedFrom)
			if err != nil {
				return nil, err
			}
		}
		if ok {
			var err error
			prefix, err = s.historyLocked(ctx, tenantID, cp.RunID, cp.LastCommittedStepSeq+1, seen)
			if err != nil {
				return nil, err
			}
		}
	}
	var own []domain.Step
	for _, st := range currentSteps {
		if beforeSeq == 0 || st.Seq < beforeSeq {
			own = append(own, st)
		}
	}
	return append(prefix, own...), nil
}

func (s *Store) SnapshotKVVersions(ctx context.Context, tenantID, snapshotID string) (map[string]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]int64{}
	runID, ok := s.snapshots[snapshotID]
	if !ok || tenantID == "" || s.runs[runID].TenantID != tenantID {
		return nil, domain.ErrNotFound
	}
	at := now()
	for _, v := range s.kv {
		if v.Key.TenantID != tenantID || v.Key.Scope != "run" {
			continue
		}
		if v.Key.OwnerID != runID || v.Deleted || v.ExpiresAt != nil && !at.Before(*v.ExpiresAt) {
			continue
		}
		out[v.Key.Name] = v.Version
	}
	return out, nil
}

func (s *Store) KVDataAt(ctx context.Context, key domain.KVKey, version int64) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := kvKey(key) + "\x00" + fmt.Sprint(version)
	var data []byte
	err := s.db.QueryRowContext(ctx, "SELECT data FROM objects WHERE kind='kvver' AND id=?", id).Scan(&data)
	var rec kvRec
	switch {
	case errors.Is(err, sql.ErrNoRows):
		rec = s.kv[kvKey(key)]
	case err != nil:
		return nil, err
	default:
		if err := json.Unmarshal(data, &rec); err != nil {
			return nil, fmt.Errorf("decode KV version: %w", err)
		}
	}
	if rec.Version != version || rec.Key != key || rec.Deleted {
		return nil, domain.ErrNotFound
	}
	return append([]byte(nil), rec.Data...), nil
}

func (s *Store) RunConversation(ctx context.Context, tenantID, runID string) ([]domain.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return nil, err
	}
	r, ok := s.runs[runID]
	if !ok || r.TenantID != tenantID || r.BranchID == nil {
		return nil, nil
	}
	var out []domain.Message
	messages, err := s.messagesLocked(ctx, *r.BranchID, 0)
	if err != nil {
		return nil, err
	}
	for _, m := range messages {
		if r.TurnID != nil {
			t, ok := s.turns[*r.TurnID]
			if ok && m.TurnID == t.ID {
				continue
			}
		}
		out = append(out, m)
	}
	return out, nil
}

func (s *Store) LoadFlow(ctx context.Context, tenantID, runID string) (domain.FlowSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureRunLocked(ctx, runID); err != nil {
		return domain.FlowSnapshot{}, err
	}
	v, ok := s.flows[runID]
	if !ok || s.runs[runID].TenantID != tenantID {
		return domain.FlowSnapshot{}, domain.ErrNotFound
	}
	return v, nil
}

func (s *Store) FlowInput(ctx context.Context, tenantID, stepID string) (json.RawMessage, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ensureStepLocked(ctx, stepID); err != nil {
		return nil, false, err
	}
	st, ok := s.steps[stepID]
	if !ok || st.TenantID != tenantID {
		return nil, false, domain.ErrNotFound
	}
	in, ok := s.flowInputs[flowInputKey(st.RunID, st.FlowNodeID)]
	if !ok {
		return nil, false, nil
	}
	return in.Value, true, nil
}

func (s *Store) flowChildrenReadyLocked(runID string) bool {
	fl := s.flows[runID]
	results := make(map[string]flow.NodeResult, len(fl.Nodes))
	pending := false
	for _, n := range fl.Nodes {
		pending = pending || n.Status == "PENDING" || n.Status == "RUNNING"
		if n.Attempt > results[n.NodeID].Attempt {
			results[n.NodeID] = flow.NodeResult{Attempt: n.Attempt, Status: n.Status}
		}
	}
	if !pending {
		return true
	}
	ready, err := flow.EarlyReady(fl.State, results)
	return err != nil || ready
}

func (s *Store) finishParentLocked(child domain.Run, status, resultRef, errMsg string) {
	if child.ParentRunID == nil {
		return
	}
	parent, ok := s.runs[*child.ParentRunID]
	if !ok {
		return
	}
	fl := s.flows[parent.ID]
	fl.Nodes = append([]domain.FlowNodeRun(nil), fl.Nodes...)
	for i := range fl.Nodes {
		if fl.Nodes[i].ChildRunID == child.ID {
			if fl.Nodes[i].Status == "CANCELLED" {
				return
			}
			fl.Nodes[i].Status = status
			fl.Nodes[i].OutputRef = resultRef
			fl.Nodes[i].Error = errMsg
		}
	}
	s.saveFlow(fl)
	if parent.Status == domain.RunWaitingChildren && s.flowChildrenReadyLocked(parent.ID) {
		parent.Status = domain.RunQueued
		parent.Version++
		s.saveRun(parent)
	}
}

func (e effectRec) matches(l domain.Lease, target string) bool {
	return e.TenantID == l.TenantID && e.RunID == l.RunID && e.StepID == l.StepID && e.Target == target
}

func (e effectRec) belongsTo(tenantID string, a attempt) bool {
	return e.Key == a.IdempotencyKey && e.TenantID == tenantID && e.RunID == a.RunID && e.StepID == a.StepID
}

func (s *Store) previousAttempt(ctx context.Context, st domain.Step) (attempt, error) {
	var data []byte
	err := s.db.QueryRowContext(ctx, `SELECT data FROM objects WHERE kind='attempt' AND parent=? AND seq=?
 AND json_extract(data,'$.step_id')=?`, st.RunID, st.CurrentAttempt, st.ID).Scan(&data)
	if err != nil {
		return attempt{}, fmt.Errorf("read previous attempt: %w", err)
	}
	var a attempt
	if err := json.Unmarshal(data, &a); err != nil {
		return attempt{}, err
	}
	if a.RunID != st.RunID || a.StepID != st.ID || a.AttemptNo != st.CurrentAttempt {
		return attempt{}, errors.New("inconsistent attempt identity")
	}
	return a, nil
}
