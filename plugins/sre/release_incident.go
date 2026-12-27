package sre

import (
	"time"

	"go-sre-harness/internal/cpkit"
	"go-sre-harness/internal/work"
)

// WorkTemplates ships the dual-branch service release incident template when
// Kubernetes service operations are enabled.
func (k *kubernetes) WorkTemplates() []work.Template {
	ts := []work.Template{ServiceReleaseIncidentTemplate()}
	if len(k.cfg.ConfigTransitions) > 0 {
		ts = append(ts, DependencyIncidentTemplate(), CorrectionTemplate(), FailbackCorrectionTemplate())
	}
	return ts
}

// ServiceReleaseIncidentTemplate runs two read-only specialist branches
// (application version vs infrastructure/dependency) sharing the pinned world
// snapshot and Work budget before proposing a bounded rollback, scale change or traffic shift.
func ServiceReleaseIncidentTemplate() work.Template {
	const verifyRates = "Prefer prometheus.error_ratio when available. For error ratios, aggregate the error numerator and the denominator across all outcomes to the same labels and time window before division. " +
		"PromQL otherwise matches error series to themselves. Cite both rates and flag missing or zero traffic as unknown. "
	return work.Template{
		ID:                    "service-release-incident",
		Version:               1,
		Kind:                  work.KindIncident,
		Queue:                 work.QueueIncident,
		RequireMachineSuccess: true,
		Stages: []work.Stage{
			{
				ID:    "investigate",
				Type:  work.StageAgents,
				Phase: "investigate",
				Agents: []work.AgentSpec{
					{
						Role:     "app_version",
						Required: true,
						AllowedTools: []string{
							"prometheus.query",
							"prometheus.error_ratio",
							"prometheus.query_range",
							"gitops.history",
							"argocd.app_status",
							"k8s.describe",
							"k8s.events",
							"k8s.log_summary",
							"kubernetes.get",
							"kubernetes.events",
							"otel.traces",
						},
						RunSpec: work.RunSpec{
							Budget: &work.AgentBudget{MaxDuration: cpkit.Duration(5 * time.Minute)},
							Goal: "Investigate application release and configuration changes on ${subjects} (\"${title}\"). ${goal.description}\n" +
								"Use k8s.describe with include_history for the last retained image when available. " +
								"Compare old and new deployment revisions under comparable traffic and request distributions. " +
								verifyRates +
								"Compare competing causes, seek disconfirming observations, and use pod log summaries when available. Do not confirm a release as the root cause from temporal overlap alone; record supporting and refuting evidence. " +
								"Consider authorized scale only for measured capacity pressure. Propose deployment.rollback only when rollback target and safety preconditions hold and regional failover lacks headroom. " +
								"Do not perform production writes.",
						},
					},
					{
						Role: "infra_dependency",
						AllowedTools: []string{
							"prometheus.query",
							"prometheus.error_ratio",
							"prometheus.query_range",
							"otel.traces",
							"otel.dependencies",
							"k8s.describe",
							"k8s.events",
							"k8s.log_summary",
							"kubernetes.get",
							"kubernetes.events",
							"cmdb.service",
						},
						RunSpec: work.RunSpec{
							Budget: &work.AgentBudget{MaxDuration: cpkit.Duration(5 * time.Minute)},
							Goal: "Investigate regional infrastructure saturation, downstream RPC dependencies and cross-region failover headroom for ${subjects} (\"${title}\"). ${goal.description}\n" +
								verifyRates +
								"Verify remote region spare capacity before recommending traffic.shift; reject failover when target headroom is insufficient. " +
								"Record independent observations and conflicts without performing production writes.",
						},
					},
				},
			},
			{
				ID:        "mitigate",
				Type:      work.StageAction,
				Phase:     "mitigate",
				OnFailure: "investigate",
				Action: &work.ActionSpec{
					FromProposal: "investigate",
					Allowed:      []string{"deployment.rollback", "traffic.shift", "deployment.scale"},
				},
			},
			{
				ID:        "verify",
				Type:      work.StageVerify,
				Phase:     "verify",
				OnFailure: "investigate",
				OnTimeout: work.OnFailBlock,
				Verify: &work.VerifySpec{
					RecheckEvery: cpkit.Duration(time.Minute),
					Timeout:      cpkit.Duration(30 * time.Minute),
				},
			},
		},
	}
}
