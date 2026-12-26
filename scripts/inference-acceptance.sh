#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
unset HARNESS_INCIDENT_GATEWAY HARNESS_PG_TEST_URL HARNESS_INFERENCE_ACCEPTANCE_CONFIG HARNESS_INFERENCE_REPORT
packages=(./internal/workengine ./internal/incident/duty ./internal/notify ./internal/app ./internal/envctx ./internal/impact ./internal/outsum ./internal/capability ./internal/policy ./internal/evidenceplan ./internal/runbook ./internal/gateway ./internal/experience ./internal/traceproof ./internal/workapi ./internal/workbench ./internal/placement ./internal/mitigation ./internal/action ./internal/store/cpsql ./internal/orchestration ./pkg/workclient ./plugins/sre)
tests='^Test(Duty|NoticeExhaustion|InvalidPolicy|SymptomTiming|IncidentDuty|IncidentSigned|IncidentCompound|IncidentRelay|IncidentNotice|IncidentUnreported|ProductionActionVersion|Fragmented|MIG|RankAndSize|ResourceApproval|Budget|VerifiedResource|ActionBudget|GPU|SharedNode|Failover|Inference|Serving|ManagedOwnership|SustainedRegression|PoolGPU|DiagnosePrefill|TrafficShift|TraceProof|RequestProof|IncidentReview|ExperienceReview|ReportUses|RecommendationsRequire|ObservationIntegrity|CompareUses|RepeatedAction|TimelinePlayback|RecoveryRequires|EffectsRequire|LiveComparison|ReviewedAuthorization|IncidentReportAcrossPages|SameQueryIsIsolatedPerTarget|MissingWestTelemetryIsNeverRecovery|ReboundAfterHoldIsNotRecovery|BothRegionsRecoveredRecordAndReplay|CounterexampleA|IngressMissingData|IngressShadow|CounterexampleB|ActionContributionSeparatesFourQuestions|KubeSentinelDelegatedScaleOut|TPOTOnlyAndStreamBreakTriggers|DrainLogSummary|PrometheusMetricSummary|ScopedDelegation|ShadowExprGate|ApprovalCard|PlanMapsDomainHypotheses|EvaluateReplicaRollout|DualBranch|SearchBeijing|RecallExcludesExpiredRevoked|NewEvidenceInvalidatesStrategy|AlertDistinguishesSameEpisodeRetry|FallbackUnauthorizedForDataClass|DurableExternalApproval|Governance|GatherWithReport|InitialSnapshot|ExpiredCriticalFact|ControlGroup|ConfigCenter|Holdout|BuildExperimentReport|CompareExperimentVariants|TrainingRecovery)'

case "${1:-}" in
  "")
    go test -count=1 -race -run "$tests" "${packages[@]}"
    go run ./cmd/harness work-bench run bench/cases >/dev/null
    go run ./cmd/harness work-bench compare bench/cases/008_inference_ttft_queue_saturation.json -variants bench/variants/inference.json >/dev/null
    ;;
  --incident-failover)
    exec go test -count=1 -race -timeout 150s -tags=incident_failover ./internal/orchestration -run '^TestIncidentPostgresPromotion$' -v
    ;;
  --incident-shadow|--incident-containers-local)
    [[ $# == 2 && $2 == /* && -f $2 ]] || { echo 'Supply an absolute gateway JSON config path.' >&2; exit 2; }
    export HARNESS_INCIDENT_GATEWAY="$2"
    go test -count=1 -timeout 90s -tags=integration ./plugins/sre -run '^TestIncidentGatewayProbe$' -v
    if [[ $1 == --incident-containers-local ]]; then
      exec scripts/acceptance-local.sh
    fi
    ;;
  --containers-local)
    exec scripts/acceptance-local.sh
    ;;
  --models-local|--multi-turn-local)
    [[ $# == 2 ]] || { echo 'Supply a report output path.' >&2; exit 2; }
    unset HARNESS_BENCH_MODEL_KEY
    export HARNESS_BENCH_MODEL_URL=http://localhost/engines/v1
    export HARNESS_BENCH_MODEL_SOCKET="${HARNESS_BENCH_MODEL_SOCKET:-$HOME/Library/Containers/com.docker.docker/Data/inference.sock}"
    [[ -S "$HARNESS_BENCH_MODEL_SOCKET" ]] || { echo 'Local model socket unavailable.' >&2; exit 2; }
    scenario=bench/cases/008_inference_ttft_queue_saturation.json
    plan=bench/variants/ttft-decision.json
    if [[ $1 == --multi-turn-local ]]; then
      scenario=bench/scenarios/ttft-multi-turn.json
      plan=bench/variants/ttft-multi-turn.json
    fi
    go run ./cmd/harness work-bench compare "$scenario" \
      -variants bench/variants/live-inference.json -live "$plan" -out "$2"
    ;;
  --postgres-local)
    bin=$(pg_config --bindir)
    scratch=$(mktemp -d /tmp/harness-inference.XXXXXXXX)
    cleanup() {
      if [[ -f "$scratch/db/postmaster.pid" ]]; then
        "$bin/pg_ctl" -D "$scratch/db" -m fast -w stop || return
      fi
      rm -rf -- "$scratch"
    }
    trap cleanup EXIT
    "$bin/initdb" -D "$scratch/db" -E UTF8 --locale=C -A trust > "$scratch/init.log"
    "$bin/pg_ctl" -D "$scratch/db" -l "$scratch/db.log" -o "-c listen_addresses='' -k $scratch -p 55432" -w start
    HARNESS_PG_TEST_URL="postgres://localhost:55432/postgres?host=$scratch&sslmode=disable" \
      go test -p 1 -race -tags=integration -count=1 -run "$tests" "${packages[@]}"
    ;;
  --live-readonly)
    [[ ( $# == 2 || $# == 3 ) && $2 == /* && -f $2 ]] || { echo 'Supply an absolute SRE JSON config path.' >&2; exit 2; }
    if [[ $# == 3 ]]; then
      [[ $3 == /* && ! -e $3 && -d ${3%/*} ]] || { echo 'Supply a fresh absolute report path.' >&2; exit 2; }
      export HARNESS_INFERENCE_REPORT="$3"
    fi
    HARNESS_INFERENCE_ACCEPTANCE_CONFIG="$2" go test -timeout 30m -count=1 -tags=inference_acceptance -v ./plugins/sre -run '^TestReadOnlyServingEnvironment$'
    ;;
  *)
    echo "Usage: $0 [--postgres-local | --containers-local | --incident-failover | --incident-shadow /absolute/gateway.json | --incident-containers-local /absolute/gateway.json | --models-local report.json | --multi-turn-local report.json | --live-readonly /absolute/path/to/sre.json [absolute-report-path]]" >&2
    exit 2
    ;;
esac
