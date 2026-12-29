package workbench

import "time"

func (b CoverageBatch) Runbook() []CoverageObservation {
	rows := make([]CoverageObservation, 0, len(b.Tasks))
	adapter := referenceAdapter()
	for _, task := range b.Tasks {
		start := time.Now()
		status, cause, ids := diagnoseSnapshot(task.Evidence)
		elapsed := time.Since(start).Microseconds()
		tokens := 0
		r := CoverageObservation{TaskID: task.ID, TaskDigest: task.Digest, AdapterDigest: adapter.Digest,
			Status: status, Cause: cause, EvidenceIDs: ids, ElapsedMicros: &elapsed, ToolCalls: 1, Tokens: &tokens}
		if status == "diagnose" {
			r.UID = task.UID
		}
		rows = append(rows, r)
	}
	return rows
}

func diagnoseSnapshot(facts []coverageFact) (string, string, []string) {
	byKind := make(map[string]coverageFact, len(facts))
	for _, f := range facts {
		if prior, ok := byKind[f.Kind]; ok && prior.Value != f.Value {
			return "abstain", "", nil
		}
		byKind[f.Kind] = f
	}
	var cause string
	var support []string
	for _, rule := range []struct{ left, leftValue, right, rightValue, cause string }{
		{"last_exit", "OOMKilled", "memory_limit_hits", "increasing", "memory_limit"},
		{"container_wait", "ImagePullBackOff", "image_registry", "manifest_unknown", "missing_image"},
		{"queue_depth", "rising", "active_slots", "saturated", "queue_saturation"},
	} {
		left, right := byKind[rule.left], byKind[rule.right]
		if left.Value != rule.leftValue || right.Value != rule.rightValue {
			continue
		}
		if cause != "" {
			return "abstain", "", nil
		}
		cause, support = rule.cause, []string{left.ID, right.ID}
	}
	if cause == "" {
		return "abstain", "", nil
	}
	return "diagnose", cause, support
}
