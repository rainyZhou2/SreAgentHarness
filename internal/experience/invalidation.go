package experience

import (
	"cmp"
	"slices"

	"go-sre-harness/internal/action"
	"go-sre-harness/internal/cpkit"
)

// AffectedRecommendation traces a downstream preauthorized or recommended
// action back to the historical incident samples or invalidated strategy that
// overturned its proof when new evidence or review findings arrived.
type AffectedRecommendation struct {
	DownstreamWorkID   string       `json:"downstream_work_id"`
	DownstreamActionID string       `json:"downstream_action_id"`
	ActionName         string       `json:"action_name"`
	ActionVersion      string       `json:"action_version"`
	TargetRef          string       `json:"target_ref"`
	ActionState        action.State `json:"action_state"`
	OriginalDigest     string       `json:"original_digest"`
	CitedSourceWorkIDs []string     `json:"cited_source_work_ids"`
	OverturnedWorkIDs  []string     `json:"overturned_work_ids"`
	Reasons            []string     `json:"reasons"`
}

// TraceAffectedRecommendations inspects historical incident samples together
// with downstream action records and returns every action whose cited
// recommendation proof was invalidated by new refuting evidence, stale review,
// unsafe action review, secondary incidents or newer counterexamples.
func TraceAffectedRecommendations(samples []Sample, downstreamActions []action.Record) []AffectedRecommendation {
	report := Summarize(samples)
	byWork := make(map[string]Sample, len(samples))
	for _, s := range samples {
		byWork[s.WorkID] = s
	}

	var out []AffectedRecommendation
	for _, act := range downstreamActions {
		var rec *action.Recommendation
		for i := range act.ApprovalLog {
			if act.ApprovalLog[i].Recommendation != nil {
				rec = act.ApprovalLog[i].Recommendation
				break
			}
		}
		if rec == nil {
			continue
		}

		var cited, overturned, reasons []string
		addReason := func(r string) {
			if r != "" && !slices.Contains(reasons, r) {
				reasons = append(reasons, r)
			}
		}
		addOverturned := func(wid string) {
			if wid != "" && !slices.Contains(overturned, wid) {
				overturned = append(overturned, wid)
			}
		}

		for wid, citedSeq := range rec.Revisions {
			cited = append(cited, wid)
			src, ok := byWork[wid]
			if !ok {
				addOverturned(wid)
				addReason("cited_source_missing")
				continue
			}
			if src.ReviewStale {
				addOverturned(wid)
				addReason("new_evidence_invalidated_review")
			}
			if src.Review == nil || src.Review.Unsafe == nil {
				addOverturned(wid)
				addReason("source_review_withdrawn_or_stale")
			} else if len(src.Review.Unsafe) > 0 {
				addOverturned(wid)
				addReason("unsafe_action_review")
			}
			if src.Secondary > 0 {
				addOverturned(wid)
				addReason("secondary_incident")
			}
			if src.Unresolved || src.RecoverySeconds == nil {
				addOverturned(wid)
				addReason("unverified_or_unresolved_source")
			}
			if src.lastSeq > 0 && citedSeq > 0 && src.lastSeq != citedSeq {
				addOverturned(wid)
				addReason("source_ledger_advanced")
			}
		}

		for _, inv := range report.Invalidated {
			if inv.Action == act.ActionName && inv.Version == act.ActionVersion && inv.Target == act.TargetRef {
				for _, wid := range inv.OverturnedByWorkIDs {
					addOverturned(wid)
				}
				for _, r := range inv.Reasons {
					addReason(r)
				}
			}
		}

		current := report.match(act.Plan)
		if current == nil || cpkit.MustHash(current) != cpkit.MustHash(rec) {
			addReason("recommendation_digest_invalidated")
		}
		if len(reasons) == 0 {
			continue
		}
		slices.Sort(cited)
		slices.Sort(overturned)
		slices.Sort(reasons)
		out = append(out, AffectedRecommendation{
			DownstreamWorkID:   act.WorkID,
			DownstreamActionID: act.ID,
			ActionName:         act.ActionName,
			ActionVersion:      act.ActionVersion,
			TargetRef:          act.TargetRef,
			ActionState:        act.State,
			OriginalDigest:     rec.Digest,
			CitedSourceWorkIDs: cited,
			OverturnedWorkIDs:  overturned,
			Reasons:            reasons,
		})
	}
	slices.SortFunc(out, func(a, b AffectedRecommendation) int {
		if c := cmp.Compare(a.DownstreamWorkID, b.DownstreamWorkID); c != 0 {
			return c
		}
		return cmp.Compare(a.DownstreamActionID, b.DownstreamActionID)
	})
	return out
}
