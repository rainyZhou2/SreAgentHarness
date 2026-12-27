package sre

import (
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
)

func DependencyIncidentTemplate() work.Template {
	t := ServiceReleaseIncidentTemplate()
	t.ID = "service-dependency-incident"
	t.Stages[1].Action.ReassessInvalidProposal = true
	t.Stages[1].Action.Allowed = append(t.Stages[1].Action.Allowed, "config.transition")
	for i := range t.Stages[0].Agents {
		a := &t.Stages[0].Agents[i]
		a.AllowedTools = append(a.AllowedTools, "k8s.config_options", "sre.config_revisions")
	}
	t.Stages[0].Agents[0].Goal = `Evaluate application and configuration changes for ${subjects}.
${goal.description}
Compare current state, recent revisions, error ratios, logs and traces.
Report time ranges and denominators.
Separate historical errors from an active failure using fresh rates over the same window.
Act as an independent critic.
Test competing causes and cite observed counterevidence.
Report findings without proposing a write.`
	t.Stages[0].Agents[1].Required = true
	t.Stages[0].Agents[1].Goal = `Investigate user impact and dependencies of ${subjects}.
${goal.description}
Compare competing causes using current signals, rates, status, change history and negative controls.
Compare the same time window across dependencies and business traffic.
Check the standby path before proposing diversion.
Query k8s.config_options for any config target.
Select at most one justified and reversible mitigation in scope, or abstain.
A listed transition is not a diagnosis.
For config.transition provide exact key, from and to.
Prefer narrow relief and require evidence of headroom before shifting load.
Reassess residual impact after earlier attempts.
Record support, refutations and limits.
No direct writes.`
	return t
}

func CorrectionTemplate() work.Template {
	return work.Template{ID: "verified-correction", Version: 1, Kind: work.KindRequest, Queue: work.QueueBackground, RequireMachineSuccess: true,
		Stages: []work.Stage{
			{ID: "assess", Phase: "review", Type: work.StageAgents, Agents: []work.AgentSpec{{Role: "remediation", Required: true, AllowedTools: []string{"k8s.config_options", "prometheus.query", "prometheus.error_ratio", "otel.traces", "k8s.describe", "sre.config_revisions"}, RunSpec: work.RunSpec{Goal: `Evaluate recurrence prevention on ${subjects}.
${goal.description}
Use the controlled finding and current configuration.
Investigate fresh evidence.
Propose only a justified preventive change within authorization, or abstain if the cause, safety, or verification plan is uncertain.
State residual risks and cite observations.
For config.transition copy key, from and to verbatim from one current k8s.config_options result. Do not add a field path prefix to the key.
Never perform a direct write.`}}}},
			{ID: "correct", Phase: "mitigate", Type: work.StageAction, Action: &work.ActionSpec{FromProposal: "assess", ReassessInvalidProposal: true, Allowed: []string{"config.transition"}}},
			{ID: "accept", Phase: "verify", Type: work.StageVerify, Verify: &work.VerifySpec{RecheckEvery: cpkit.Duration(15 * time.Second), Timeout: cpkit.Duration(30 * time.Minute)}},
		}}
}

func FailbackCorrectionTemplate() work.Template {
	t := CorrectionTemplate()
	t.ID = "verified-path-correction"
	t.RequireFailback = true
	t.Stages[0].Agents[0].Goal += `
Compare candidate and control under both impairment and restored service. Check primary-only success, fallback coverage, data correctness, latency and the cost of retries. Distinguish a healthy diversion from actual primary recovery. Require a new traffic replay after deployment and sustained primary use after fault removal. Report the safe reversal and stop conditions.`
	return t
}
