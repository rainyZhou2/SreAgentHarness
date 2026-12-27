package sre

import (
	"time"

	"go-sre-harness/internal/continuous"
	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/eventing"
	"go-sre-harness/internal/outcome"
	"go-sre-harness/internal/work"
)

// WorkTemplates ships the inference incident scenarios.
func (i *inference) WorkTemplates() []work.Template {
	return append([]work.Template{InferenceLatencyTemplate(), InferenceContinuousTemplate()}, InferenceIncidentTemplates()...)
}

// InferenceContinuousTemplate monitors repeated inference incidents within a lifetime budget.
func InferenceContinuousTemplate() work.Template {
	t := InferenceLatencyTemplate()
	t.ID, t.RepeatFrom = "inference-continuous", "observe"
	t.Limits = work.Limits{MaxRuns: 200, MaxActions: 50, MaxReplans: 20, MaxDuration: cpkit.Duration(30 * 24 * time.Hour)}
	t.Stages = append([]work.Stage{{ID: "observe", Type: work.StageWait, Phase: "detect",
		Wait: &continuous.Spec{Mode: continuous.OnEvent, Purpose: "inference serving anomaly",
			Predicate: &eventing.Predicate{Sources: []string{"inference"},
				EventTypes: []string{"inference.ttft_breach", "inference.tpot_breach", "inference.stream_break"}}}}}, t.Stages...)
	return t
}

const layerInvestigation = "Compare diagnosis.layers for GPU, NCCL, network and storage. Record supporting, contradicting and unknown signals. " +
	"Respect scale_blocked. Verify pod ownership and timing independently. A last XID, host wait or coincident spike alone cannot establish causality. " +
	"When a request trace is available, use inference.trace to compare affected and healthy workers. "

// InferenceLatencyTemplate verifies the configured service objectives after mitigation.
func InferenceLatencyTemplate() work.Template {
	return work.Template{ID: "inference-latency", Version: 2, RequireMachineSuccess: true, Kind: work.KindIncident, Stages: []work.Stage{
		{ID: "investigate", Type: work.StageRun, Phase: "investigate", Run: &work.RunSpec{Goal: "Investigate ${title} on ${subjects}. ${goal.intent}. ${goal.description}\n" +
			"Identify the actual trigger (TTFT, TPOT or stream interruption). Check ingress demand, satisfaction and required strata. " +
			"Use inference.diagnose first. " + layerInvestigation + "Then use gpu.status, " +
			"prometheus.query and gitops.history/argocd change events to confirm the cause (gpu_fault, kv_cache_pressure, " +
			"capacity, prefill_saturation, decode_backpressure or regression). Use submit_conclusion.proposed_action " +
			"with name, target and object args only for a supported mitigation. For separate pools use serving.scale_prefill " +
			"or serving.scale_decode on the diagnosed pool Deployment with an absolute replicas count. " +
			"For other subjects use deployment.scale, deployment.rollback, traffic.shift or node.cordon only when in scope. " +
			"Do not perform production writes yourself."}},
		{ID: "mitigate", Type: work.StageAction, Phase: "mitigate", OnFailure: "investigate", Action: &work.ActionSpec{
			FromProposal: "investigate", Allowed: []string{"serving.scale_prefill", "serving.scale_decode", "deployment.scale", "deployment.rollback", "traffic.shift", "node.cordon"}}},
		{ID: "verify", Type: work.StageVerify, Phase: "verify", OnFailure: "investigate", OnTimeout: work.OnFailBlock,
			Verify: &work.VerifySpec{RecheckEvery: cpkit.Duration(time.Minute), Timeout: cpkit.Duration(30 * time.Minute)}},
		{ID: "review", Type: work.StageRun, Phase: "review", OnFailure: work.OnFailSkip, Run: &work.RunSpec{Goal: "Write a " +
			"postmortem candidate for ${title} on ${subjects}. ${goal.intent}. Identify the TTFT, TPOT or stream trigger, " +
			"timeline, evidence, mitigation and its measured effect on ingress and backend SLOs, " +
			"capacity follow-ups (replica floor, KV cache sizing, autoscaling on queue depth).\nInvestigation: ${stage.investigate.summary}"}},
	}}
}

// TTFTSuccess requires healthy latency, queue depth and observed traffic.
func TTFTSuccess(ref string, slo float64) outcome.Spec {
	return recoveryGoal(InferenceService{Ref: ref, TTFTSLO: slo, QueueLimit: 4})
}

func recoveryGoal(s InferenceService) outcome.Spec {
	spec := InferenceSuccess(s)
	spec.AllOf = append(spec.AllOf,
		outcome.Objective{ID: "queue", Kind: outcome.KindMetric, TargetRef: s.Ref, Window: spec.StableFor, MinSamples: 3,
			Metric: &outcome.MetricExpr{Source: "inference", Query: "queue_depth", Aggregate: outcome.AggMax, Operator: "<", Threshold: s.QueueLimit}},
		outcome.Objective{ID: "traffic", Kind: outcome.KindMetric, TargetRef: s.Ref, Window: spec.StableFor, MinSamples: 3,
			Metric: &outcome.MetricExpr{Source: "inference", Query: "ttft_request_rate", Aggregate: outcome.AggMin, Operator: ">", Threshold: 0}})
	for j := range spec.AllOf {
		spec.AllOf[j].Freshness = cpkit.Duration(time.Minute)
	}
	return spec
}

// InferenceIncidentTemplates adds an opt-in parallel inference incident graph. The caller must supply the service's machine
// recovery goal (for example TTFTSuccess); inference.diagnose and the existing
// Action adapters provide observations and controlled proposals, not success.
func InferenceIncidentTemplates() []work.Template {
	mitigation := InferenceLatencyTemplate()
	mitigation.ID, mitigation.Version = "inference-mitigation", 2
	mitigation.RequireMachineSuccess = true
	// Postmortem drafting belongs after recovery, not on the mitigation path.
	mitigation.Stages = mitigation.Stages[:3]
	rca := work.Template{ID: "inference-rca", Version: 2, Kind: work.KindIncident, Queue: work.QueueBackground,
		Stages: []work.Stage{
			{ID: "investigate", Type: work.StageRun, Phase: "investigate", Run: &work.RunSpec{Goal: "Investigate ${title} on ${subjects}. ${goal.intent}. ${goal.description} Identify the triggering TTFT, TPOT or stream SLO and compare ingress and backend evidence.\nUse read-only inference.diagnose, GPU, metrics and change evidence. " + layerInvestigation + "Record hypotheses and causal evidence. Distinguish trigger, root cause and contributing factors. Recovery and a successful mitigation do not prove a root cause. State unknown or inconclusive when evidence is insufficient. Do not perform production writes."}},
			{ID: "review", Type: work.StageConfirm, Phase: "review", Confirm: &work.ConfirmSpec{Prompt: "Review the RCA evidence and its current Decision verdict. Confirm that the investigation is complete, including an explicitly inconclusive result when appropriate. This does not verify service recovery."}},
		}}
	parent := work.Template{ID: "inference-incident", Version: 2, Kind: work.KindIncident, Queue: work.QueueIncident, RequireMachineSuccess: true,
		Graph: &work.GraphSpec{Children: []work.ChildSpec{
			{Key: "mitigation", Template: mitigation.ID, Required: true, InheritSuccess: true, Intent: "Restore inference service: ${goal.intent}", Description: "${goal.description}", Constraints: work.Constraints{ProductionWrites: work.WritesApprovalRequired}},
			{Key: "rca", Template: rca.ID, Intent: "Investigate inference root cause: ${goal.intent}", Description: "${goal.description}", Constraints: work.Constraints{ProductionWrites: work.WritesForbidden}, Queue: work.QueueBackground},
		}},
		Stages: []work.Stage{
			{ID: "coordinate", Type: work.StageChildren, Phase: "mitigate", OnFailure: work.OnFailBlock},
			{ID: "verify", Type: work.StageVerify, Phase: "verify", OnFailure: work.OnFailBlock, OnTimeout: work.OnFailBlock},
		}}
	return []work.Template{parent, mitigation, rca}
}

func (i *inference) EventGoals() []work.EventGoal {
	goals := make([]work.EventGoal, 0, len(i.order)*3)
	for _, ref := range i.order {
		s := i.byRef[ref]
		primary, shadow := recoveryGoals(s)
		targets := map[string]string{}
		if s.Prefill != nil {
			targets["serving.scale_prefill"] = s.Prefill.Ref
		}
		if s.Decode != nil {
			targets["serving.scale_decode"] = s.Decode.Ref
		}
		for _, tplID := range []string{"inference-latency", "inference-mitigation"} {
			tmap := make(map[string]string, len(targets))
			for k, v := range targets {
				tmap[k] = v
			}
			goals = append(goals, work.EventGoal{
				Key:     work.EventGoalKey{TemplateID: tplID, Subject: ref},
				Success: primary,
				Shadow:  shadow,
				StageID: "mitigate",
				Targets: tmap,
			})
		}
		// Parallel parent template binds machine success and shadow specs plus
		// pool subjects so its mitigation child stays within the parent's scope.
		var poolSubjects []string
		for _, poolRef := range []string{targets["serving.scale_prefill"], targets["serving.scale_decode"]} {
			if poolRef != "" {
				poolSubjects = append(poolSubjects, poolRef)
			}
		}
		goals = append(goals, work.EventGoal{
			Key:      work.EventGoalKey{TemplateID: "inference-incident", Subject: ref},
			Success:  primary,
			Shadow:   shadow,
			Subjects: poolSubjects,
		})
	}
	return goals
}
