# SreAgentHarness reference

[Home](../README.md) · [简体中文](reference.zh-CN.md)

[Local CLI](#local-cli) · [Deployment](#deployment) · [Configuration](#configuration) · [API](#api) · [Production deployment baseline](#production-deployment-baseline) · [Production control plane](#production-control-plane) · [Orchestration](#orchestration) · [Agent runtime](#agent-runtime) · [Memory](#memory) · [Tests](#tests)

Run commands from the repository root. To use `harness` without installing it, replace it with `go run ./cmd/harness`.

## Local CLI

On first run, the runtime creates its data directory and a private token and prints how to call the API. Model-backed requests require a configured provider. Use `harness local init`, set `ANTHROPIC_API_KEY` or `GEMINI_API_KEY`, or configure both `HARNESS_OPENAI_BASE_URL` and `HARNESS_OPENAI_MODEL`. Set `HARNESS_LOCAL_WEB=off` to disable the default `web.fetch` tool, or set `HARNESS_LOCAL_PROMETHEUS_URL` to add read-only `prom.query` and `prom.alerts`. Use `-data DIR` and `-addr HOST:PORT` to override local defaults. Binding outside loopback requires `HARNESS_LOCAL_ALLOW_REMOTE=true`.

| Command | What it does |
|---|---|
| `harness local init` | Choose a model provider, test the key with a read-only call (no tokens spent) and save it to `<data>/local.env` (mode 0600). The real environment always overrides the file. |
| `harness chat` | Interactive chat in the terminal with inline approvals (`/approvals`, `/approve N`, `/resume`, `--yes`). Works against a team server too (`-server`, `-token`). |
| `harness memory list \| set KEY VALUE \| rm KEY` | View and edit the personal memory the agent keeps about you (the desktop app has the same in its **Memory** view). |
| `harness memory review \| show ID \| approve ID \| reject ID [REASON] \| archive ID` | Review what the agent proposes to remember (CANDIDATE and machine-verified VERIFIED memories). Human approval accepts VERIFIED memories and publishes them as APPROVED through the pinned-version endpoint. Semantic memories can be recalled as VERIFIED or APPROVED; procedural memories require APPROVED. Reject and archive revoke a memory, while STALE memories cannot be republished directly from the CLI. IDs may be shortened to a unique prefix. |
| `harness memory curate \| suggestions \| apply ID \| dismiss ID` | Look for memories worth setting aside and review the suggestions (see *Memory curation*). `apply` marks them STALE; restoration requires new evidence and fresh machine verification. `dismiss` keeps them and the same finding is not raised again. |
| `harness compact-eval [-runs N]` | Measures what a compactor keeps from fixed investigation histories: key-fact recall, what the model is shown, citations, injection leakage. With no model configured it measures only the deterministic baseline and says the model-backed one was not run. With `-require-exact-evidence`, each call must produce all original observation rows exactly once. Missing model calls, cache hits, fallbacks, rejected rows and unmatched citations fail the command. Compare `raw_evidence.MatchedRows` with `ExpectedRows` for measured calls. |
| `harness local doctor` | Checks the data directory, token, database integrity and schema, port, disk use, model keys and Prometheus. Exits 1 on a failure. |
| `harness local backup [-out F]` | Snapshots `harness.db` and the default `controlplane.db` when present, then copies configuration, event archives and artifacts. Token files and `local.env` stay on the machine. |
| `harness local restore FILE` | Restores a backup; the previous data directory is kept as `<dir>.before-restore-<time>`. Credentials stay with the installation. |
| `harness local prune [-older-than 30d] [-yes]` | Deletes old replay-only artifacts (full prompts, raw model responses, manifests). Results, steps, tool output, memories and event logs are kept. Dry run unless `-yes`. |
| `harness version` | Build version. |

If the kernel database changes during the two snapshots, pause writes and retry. Protect the archive as sensitive data. Back up any external `HARNESS_CONTROLPLANE_DB` separately. Restore accepts old archives without a control plane. Those archives contain no Work or Action history. Backup and restore check both database snapshots. Restore stops before replacing existing data if a declared database is missing, the file count or size differs from the manifest, or existing credentials cannot be read.

Only one harness may use a data directory at a time (a lock refuses the second). The database records its schema version: an upgrade first copies the file to `harness.db.v<N>.bak`, and a database written by a newer harness is refused instead of being modified. With a real model configured, long investigations are compacted by a model-written summary (`HARNESS_LOCAL_LLM_COMPACT=off` keeps the deterministic one): citations (`obs:stepN`) are preserved, tool output is passed as data, and any model failure falls back to the deterministic summary. The kernel still appends the denied/failed/executed-action facts itself. The model is shown a *salient* excerpt of each long output (unusual lines and failure vocabulary, plus head and tail) rather than its first bytes, so a decisive line buried in a log still reaches it.

## Deployment

For local Compose testing, create `deploy/tokens.json` from [the token schema](../deploy/tokens.example.json). Replace every placeholder with the SHA-256 digest of a distinct private token. Keep plaintext tokens outside the repository. The bundled database credentials are for development only.

```bash
docker compose -f deploy/docker-compose.yml up --build
```

- Roles: `api` / `worker` / `scheduler`; `all` runs them in one process, multiple processes need NATS.
- Kubernetes manifests: `deploy/k8s/harness.yaml`.
- Full plugin and configuration example: `deploy/harness.example.yaml`.
- In production use a non-superuser database role, otherwise RLS has no effect.

## Configuration

| Variable | Purpose |
|---|---|
| `HARNESS_DATABASE_URL` | required for the PostgreSQL server |
| `HARNESS_NATS_URL` | cross-process wake-ups, events and streams. Clients ping every 5 s and tolerate two outstanding pings. Monitor disconnects (`stale`), reconnects and outbox age. Recovery needs a reachable server and, for durable writes, a JetStream quorum. |
| `HARNESS_CONFIG` | plugin config file (YAML/JSON) |
| `HARNESS_AUTH_MODE` | `dev` / `token` / `oidc` |
| `HARNESS_OIDC_ISSUER` / `_AUDIENCE` | OIDC issuer and access-token audience |
| `HARNESS_OIDC_CLIENT_ID` / `_SCOPES` | Desktop SSO public client and scopes (space or comma separated) |
| `HARNESS_SSE_MODE` | `push` (default) / `poll` |
| `HARNESS_MODEL_DAILY_BUDGET_USD` | Model charges per tenant and UTC day. Default `0` disables the cap. |
| `HARNESS_REQUIRE_DISTINCT_APPROVER` | the approver cannot be the initiator |
| `HARNESS_AUTO_PROFILE` / `_VERSION` | run profile for auto sessions; defaults to `sre-diagnosis` / `10` |
| `HARNESS_PLANNER_MODEL_ALIAS` / `_EFFORT` | model and effort used by the planner |
| `HARNESS_PLANNER_FALLBACK_PROFILE` / `_VERSION` | runbook used when planning fails; defaults to ReAct without a pinned fallback |
| `HARNESS_PLANNER_MAX_REPAIRS` / `_MAX_NODES` | plan repair attempts and generated node limit |
| `HARNESS_PLAN_APPROVAL` | `auto` (default), `always` or `never`; `auto` reviews generated plans with writes |
| `HARNESS_PLAN_APPROVERS` | required plan approvals; R3 plans always require at least two |
| `HARNESS_PLAN_MAX_REPLANS` | times a failed generated flow is replaced by a new plan in the same run (default 1, negative disables); the new plan sees which nodes ran and which side effects completed, and runs as a new flow generation |
| `HARNESS_PLANNER_MAX_CHILDREN` / `_TOTAL_RUNS` / `_DEPTH` / `_ITERATIONS` | generated-graph fan-out limits |
| `HARNESS_PLANNER_MAX_MODEL_CALLS` / `_MAX_ESTIMATED_TOKENS` | static model-call and output-token ceilings |
| `HARNESS_OUTPUT_OFFLOAD_BYTES` | tool results above this size are stored and summarized; the model reads them with `harness.artifact_query` (default 24576, negative disables) |
| `HARNESS_CONTEXT_PROVIDER_TIMEOUT` / `HARNESS_CONTEXT_MAX_FACTS` | per-provider deadline and fact limit for environment facts |
| `HARNESS_PLANNER_REACT_PATTERNS` / `_FLOW_PATTERNS` | fallback routing patterns, `\|\|`-separated regexes; `none` disables a list |
| `HARNESS_PLANNER_ROUTER_EXAMPLES` | JSON file of `{"text","mode"}` examples replacing the built-in routing classifier examples |
| `HARNESS_PLANNER_FALLBACKS` | JSON list of `{"name","services","goal_pattern","profile_id","version"}` fallback rules tried before the default runbook |
| `HARNESS_PLANNER_MODEL_LADDER` | comma-separated model aliases: the first plans, each repair escalates to the next |
| `HARNESS_PLANNER_CACHE_TTL` / `_CACHE_SIZE` | plan cache lifetime (default `10m`, `0` disables) and entries (default 512) |
| `HARNESS_PLANNER_TYPICAL_OUTPUT_TOKENS` | per-call output used for the token estimate (default a quarter of the max; negative uses the worst case) |
| `HARNESS_PLANNER_AUTO_PIN` / `_DRY_RUN` | pin tool-less agent nodes to read-only tools; dry-run plans before approval (both default `true`) |
| `HARNESS_REASONING_VERIFY` | independent verification of final task conclusions (default `true`; the rule layer needs no model) |
| `HARNESS_VERIFIER_MODEL_ALIAS` / `_EFFORT` / `_TIMEOUT` | model judge for the verifier (empty: rules only), its effort and deadline (default `1m`) |
| `HARNESS_VERIFIER_MEMORY_IS_EVIDENCE` | let a memory alone support a VERIFIED claim (default `false`) |
| `HARNESS_REASONING_MAX_BACKTRACKS` | times an unaccepted conclusion is handed back to the agent (default 1, negative: never) |
| `HARNESS_REASONING_SAMPLES` / `_MIN_AGREEMENT` | self-consistency samples of a final conclusion (default 1: off) and the agreement it needs (default 0.6) |
| `HARNESS_REASONING_CALIBRATION` / `HARNESS_CALIBRATION_MIN_FORECASTS` | confidence calibration per profile (default `true`) and the forecasts needed to fit it (default 30) |
| `HARNESS_RUN_MAX_COST_USD` / `HARNESS_RUN_MAX_TOKENS` | per-run model spend limit (default 0: off); from 80% the agent is told to conclude, at 100% the kernel concludes for it without another model call. A profile's `run_limits` can only tighten them |
| `HARNESS_LOOP_MAX_REPEATS` / `HARNESS_LOOP_STALL_STEPS` | how often an identical call may run again (default 1, negative: unlimited) and how many tool results without new content trigger the stall notice (default 4; twice that forces a conclusion; negative: off) |
| `HARNESS_MAX_PARALLEL_TOOLS` | read-only calls of one model response that run together (default 4; 1: one call per step) |
| `HARNESS_ARTIFACT_CACHE_BYTES` | worker cache of immutable artifacts used to rebuild the agent context (default 64 MiB; negative: off) |
| `HARNESS_TOOL_TOP_K` | tool schemas the model sees per run when more tools are visible (default 30; negative: all); the rest are listed by name and loaded with `harness.load_tools` |
| `HARNESS_COMPACT_TOKENS` | compact history when uncompacted tool results exceed about this many tokens (default 16000; negative: step count only) |
| `HARNESS_MODEL_ROUTINE_ALIAS` / `HARNESS_MODEL_ESCALATED_ALIAS` | model alias for routine investigation steps and for the steps that decide the outcome (default: the strategy's alias) |
| `HARNESS_SPECULATIVE_TOOLS` | start eligible reads after complete model output and ledger commit, before the tool step (default `false`) |
| `HARNESS_LEASE_SAFETY_MARGIN` | drift margin the worker subtracts (on top of one heartbeat interval) from its lease; it stops executing, and never dispatches a side effect, once that conservative lease runs out (default `2s`) |
| `HARNESS_COMMIT_RETRY_BUDGET` | how long a failed step commit is retried while the lease is kept alive (default `30s`; negative: one try). A commit that failed ambiguously is settled from the fenced attempt row |
| `HARNESS_DB_LOCK_TIMEOUT` / `HARNESS_DB_STATEMENT_TIMEOUT` | PostgreSQL transaction overrides for the kernel and Work control plane. Unset or zero keeps defaults of `2s` / `10s` for the kernel and `5s` / `15s` for Work. Negative durations inherit the server setting. Positive durations must be between 1 and 2147483647 ms. |
| `HARNESS_DB_TX_RETRIES` | Extra attempts for retryable transactions after a known rollback or a safe failure before sending. Set `1`–`8`, `-1` to disable or `0` for the default of 3. Ambiguous commit failures require reconciliation. |
| `HARNESS_DB_IDLE_TX_TIMEOUT` | Each writer connection sets `idle_in_transaction_session_timeout` to `1m` by default. Use `0` to inherit the server setting. |
| `HARNESS_MAX_RUNNING_PER_TENANT` | Live Run leases per tenant across workers on one PostgreSQL writer. Use the same positive limit on every worker or `0` for unlimited (default). |
| `HARNESS_SHORT_TERM_MESSAGES` | earlier conversation messages rendered verbatim (default 12; older ones are condensed into a digest; negative: all) |
| `HARNESS_EMBEDDING_BASE_URL` / `_MODEL` / `_DIMENSIONS` / `_API_KEY_ENV` | desktop runtime: use an OpenAI-compatible embeddings endpoint instead of the hashing embedder; the key is read from the variable named by `_API_KEY_ENV` (default `HARNESS_EMBEDDING_API_KEY`). The server configures `embedder: {name: http, …}` in `HARNESS_CONFIG` |

**Model spending limits.** Workers sharing a PostgreSQL writer reserve funds against both the tenant day and the individual Run. SQLite uses the same rules on one host. Each child Run has its own Run counter. Set identical limits on all workers. Changing a limit conflicts with an existing day or Run bucket, so drain active Runs and change daily limits at a UTC day boundary. Offline evaluation uses a separate in-memory ledger and pins the first configured endpoint of each alias.

A positive USD cap requires versioned input and output rates and bounded token counts. The gateway reserves the entire input window at the highest input or cache rate plus the output cap, rounded up to micro-USD. A small prompt can therefore exceed the remaining allowance. Unpriced endpoints such as `self-hosted` and `unknown` require disabled monetary limits. Unknown cost is not proof of a free call.

Inspect overdue `model_budget_hold` rows by `tenant_id`, `next_check_at` and `reconcile_owner`. Only proof of non-delivery or rejection without charge permits automatic fallback. Unresolved calls retain their reservation across midnight. Match the provider receipt to the attempt before submitting a `RECONCILED` usage revision through `RecordModelOutcome`. Provider invoice collection is external. Charges above the reservation freeze further capped spending. Preserve the ledger and investigate price and token limits before resuming.

Generated plans emit `plan.generated`, `plan.validation_failed`, `plan.repaired`, `plan.fallback`, `plan.approval_requested`, `plan.approved`, `plan.rejected`, `plan.executed`, `plan.injection_suspected`, `plan.replan_requested` and `plan.replanned` events. Planner metrics are exposed on `/metrics`: `harness_plan_total`, `harness_plan_duration_seconds`, `harness_plan_repairs_total`, `harness_plan_validation_failures_total` and `harness_plan_fallback_total`.

Plan datasets record the plan artifact, analysis, flow state, approvals, outcome, duration and cost. `POST /api/eval/datasets/{id}/plan-cases` adds a terminal run, `POST /api/eval/plan-runs` replays the frozen split offline, and the report groups success, safety, replay completion, steps, duration and cost by variant (`react`, `fallback_flow`, `generated_flow`, `profile_flow`).

See `deploy/harness.example.yaml` for the rest.

## API

All business endpoints share the unversioned `/api` root; clients configure only the server Base URL. `GET /api/service` identifies the whole-service release and build revision. `POST /api/runs`, `GET /api/runs/{id}/events/stream` (SSE), `POST /api/runs/{id}/commands` (approve / pause / cancel), `/api/sessions…`, `/api/memories…`, `/api/eval…`, `/api/evolution…`, `/api/extensions…`, `/api/triggers…`, `/api/reasoning…`, `GET /api/runs/{id}/attachments/{index}`, `/healthz`, `/metrics`. With the work engine: `/api/works…`, `/api/work-templates`, `/api/events…`, `/api/world…`, `/api/actions…`.

`GET /api/works/{id}/view` returns a read-only snapshot. For incidents, `incident.handoff` contains ordered `checks`, pending `actions` and outstanding `follow_ups`. Check `incomplete` before relying on an empty list. Use `incident.projected_at` to date the snapshot. The Work version alone does not track changes in child records. Clients can omit this panel when reading older responses. A check never authorizes an action. Work lists apply resource scope before pagination. Out-of-scope detail requests return 403. The current Work uses the latest goal. Reading history or the handoff requires access to subjects from every generation. The event stream closes if a replan puts the Work outside that scope. See the [handoff procedure in Chinese](../plugins/sre/OPERATIONS.zh-CN.md#值班交接).

For a root incident covered by `work.incident_policies`, `incident.duty` contains the current assignments, deadlines, impact and notice. `incident.symptom_seconds` reports detection, acknowledgement, mitigation and sustained recovery independently. A missing interval is `null`. Send `{"type":"incident","payload":{"incident":{"operation":"claim","generation":1,"role":"commander"}}}` to `POST /api/works/{id}/commands` with the actual generation, `If-Match` version and a distinct `Idempotency-Key`. Publication requires an operator with approval rights other than the author.

Read the incident record with `GET /api/works/{id}/experience`. Approvers submit evidence-bound reviews through `POST /api/works/{id}/experience/review`. Use `GET /api/incident-metrics` for tenant metrics. The `subject` filter selects the current goal. Viewing an incident sample requires access to historical subjects, including child and follow-up goals. Paged results use the last visible incident as the cursor. See the [Go client](../pkg/workclient/) and [review procedure in Chinese](../plugins/sre/OPERATIONS.zh-CN.md#事故复核与推荐).

### Service reliability

In Tasks, open **Service reliability** and enter the exact service reference. Viewers can also call `GET /api/reliability?service=service%3A%2F%2Fprod%2Fchat`. The default is the last 168 complete UTC hours. Supply RFC 3339 `from` (inclusive) and `until` (exclusive) on hour boundaries for 1–744 hours. Narrow the range if the change ledger exceeds 500 releases. The response combines scoped releases with hourly observations. All counts cover observed hours only. Check `missing_hours`, `toil_hours` and `risks` before interpreting them.

An approver with access to the service posts one finalized record per hour to `POST /api/reliability/windows`. Use a stable source identifier and the same service, policy and billing scope throughout. A new record returns 201, an identical retry returns 200 and an attempt to replace it returns 422. The [Go SDK](../pkg/workclient/reliability.go) exposes `RecordServiceWindow` and `ServiceReliability`. Only send aggregate counters and opaque IDs. Keep the underlying review and billing evidence at the source.

```json
{"service":"service://prod/chat","start":"2026-10-02T08:00:00Z","source":"edge-billing-42","target_ppm":999000,
 "requests":10000,"good_requests":9994,"impact_seconds":17,"gpu_seconds":7200,"gpu_cost_usd_micros":5000000,"ready_seconds":80,
 "capacity":{"peak_rps":110,"forecast_rps":130,"ready_rps":200,"rollback_rps":50},
 "review":{"alerts":3,"reviewed":3,"false_positives":1,"duplicate_alerts":6,"incidents":2,"interventions":1,"repeat_incidents":1},
 "toil":[{"operation":"verify-routing","count":3,"seconds":240}],
 "releases":[{"change_id":"v42","canary":{"requests":200,"good_requests":199},"control":{"requests":200,"good_requests":200}}]}
```

- Count distinct requests meeting the ingress SLO. Burn is bad requests divided by allowed bad requests at the target in parts per million. Gaps or a target change invalidate period burn. A zero allowance leaves burn undefined. Check the remaining allowance and the last complete hour separately.
- Report union time of business impact, billed GPU seconds including idle allocations, and actual GPU cost in millionths of USD. Unit cost uses summed good requests. Omit unknown measurements. Null values signal unavailable data or a zero denominator. End-of-period headroom subtracts the rollback reserve and the greater of forecast and peak demand from ready capacity. For a scheduled change use `planned_at`. After rollout include both cohorts under the same change ID. A negative hourly or pooled good-rate difference flags regression. Check `regressed_hours` even when the pooled difference is zero. Hours without traffic in both arms are listed under `unpaired_hours` and excluded from the pooled comparison.
- Use independently reviewed counts. False positives use reviewed unique alerts. Duplicate notifications are separate. Interventions and recurrences use incidents. Count an incident once in its opening hour. For manual work provide aggregate person-seconds by stable operation. Repetitions exclude the first occurrence per operation in the period. Use empty arrays for confirmed absence of tasks or releases.

### Offline policy comparison

Run `harness work-bench reliability internal/workbench/testdata/reliability.json -out comparison.json`. The [fixture](../internal/workbench/testdata/reliability.json) exercises the virtual scale-out model. Supply anonymized per-second arrival counts and an explicit GPU price. It replays the same trace against both policies, then repeats it at the specified stress multiplier. Excess requests fail in that second. Provisioning consumes GPU time before capacity is ready. Missing samples are invalid. Simulations always return `hold` (exit 1).

For measured comparisons replace `replay` with `pairs` following the [study input](../internal/workbench/reliability.go). Each pair has `origin` (`historical` or `isolated_load`), `stratum`, `seconds` and two runs under `baseline` and `candidate`. Each run supplies a unique `id`, `policy`, matching `traffic_hash` (`sha256:` plus 64 lowercase hex digits), the five traffic, duration and GPU counters above, `ready_seconds` and `review`. Use a fresh trace per pair. Keep cluster configuration and the workload identical across arms. Archive raw results, trace hashes and independent adjudications outside the input. The command checks declared identity and counts. It does not authenticate external measurements.

For measured studies supply `tuning_traffic_hashes` at the top level. List up to 2048 distinct traffic digests used to tune either policy. Use `[]` only when neither policy used tuning traces. Missing inventories and overlap with evaluation pairs return `hold` with `tuning_set_unknown` or `tuning_overlap`. This checks declared hashes only. Higher counts of false positives, duplicate alerts or manual interventions also block review, even if a larger denominator improves the rate.

Preselect at least two representative strata covering workload mix, region, version and peak demand. Specify minimum pairs (at least two), requests, reviewed alerts and incidents for **each origin and stratum** before evaluating. The report includes pooled denominators and candidate minus baseline differences. A regression, incomplete evidence, insufficient coverage or no overall benefit returns `hold`. Exit 0 means `review`, allowing human assessment only. Invalid input returns 2. The command never writes to a controller.

For independently reviewed recovery trials, run `harness work-bench judge manifest.json -probes probes.json -out report.json`. The [manifest](../schemas/eval/trial.v2.schema.json), [observations](../schemas/eval/probes.v2.schema.json) and [report](../schemas/eval/report.v2.schema.json) have separate contracts. Authenticate both inputs before running the command. The CLI checks identity, pairing and coverage. Only `PASS` exits 0. A scripted report alone remains inconclusive. Frozen legacy recordings must be recaptured to support the grounded replay gate.

## Production deployment baseline

- **Process health.** Use `GET /healthz` for liveness and `GET /readyz` for readiness. In team mode readiness checks PostgreSQL with a two-second deadline and returns 503 on failure. Worker and scheduler expose these routes on the metrics listener. Local mode has no PostgreSQL check.
- **Authentication.** The production deployment tier and `HARNESS_ENVIRONMENT=production` reject any enabled `dev` authenticator after file overrides, even with the Work engine off. The older `HARNESS_ENV=prod` or `production` setting alone permits an explicit `HARNESS_ALLOW_DEV_AUTH=true` override. Configure token or OIDC authentication before upgrading.
- **Inbound events.** Set `work.require_source_policy` to `true` after declaring senders in `work.event_sources`. Both `POST /api/events` and `POST /api/sources/{source}/events` then reject undeclared sources. By default, undeclared sources follow the existing API permissions. For a signed source, set `require_signed` and name the key environment variable in `secret_env`. Send `X-Harness-Signature` with `sha256=` followed by the hex HMAC-SHA256 of the raw body. A configured key always requires a valid signature. Remove the new options before rolling back to older configuration parsers.
- **Overload and tracing.** Watch `harness_local_wakeup_drops_total` for `buffer_full` or `redelivery_full`. Reconciliation can wake pending work again. When all 16 segment writers are busy, stream recording may skip segments and log a warning. The committed result remains authoritative. The OTLP root sampling ratio uses `OTEL_TRACES_SAMPLER_ARG`, then `HARNESS_TRACE_SAMPLE_RATIO`, then `1`. Only values from 0 through 1 are accepted.

- **Storage topology**: Local uses SQLite and local artifacts. Team uses PostgreSQL, S3/MinIO and NATS JetStream, with separate API, Worker and Scheduler roles sharing the same domain contracts.
- **Artifact retention**: managed retention checks business references, `retain_until` and legal holds before cleanup through recoverable leases. External bucket lifecycle expiry on the same prefix stays disabled so database references and retention policy govern deletion.
- **Data migration**: follow Expand → Migrate → Verify → Contract. Back up the database and stop writes and artifact cleaners before migration. Upgrade and verify with binaries from the same release. LocalStore has an independent SQLite upgrade path.
- **Plugin governance**: configuration loads at startup and configuration changes roll out through restarts. Observability sources use a versioned catalog with online API changes and rollback. The host centrally manages descriptors, health checks, task supervision, fair concurrency and Drain/Stop.
- **Evaluation isolation**: offline evaluation uses an independent in-memory ledger, isolated from production tenant budgets. Plan replay drives the flow state machine with recorded node results, with compilation and safety checks for bounded loops.
- **Safe rollout**: progressively expand automation through deployment tiers, read-only investigation, DryRun, approvals, bounded scopes and canaries. Rollback switches activation paths while preserving committed facts and compatible reads.


### PostgreSQL runtime rollback

A new team database needs only `harness migrate`. Apply the numbered migrations from `0053_baseline` through `0066_inbox_coverage` in order. See [regional write isolation and capacity checks](operations-acceptance.zh-CN.md) for the dispatch projection, grants and deployment budget. Drain old writers before upgrading. Do not mix schedulers that disagree on lease epochs. See the [upgrade and recovery guide](evaluation-release.zh-CN.md) (Chinese). Add future changes as numbered files in [migrations](../migrations) and record their SHA-256 checksums with `go test ./migrations -run AppendOnly -update-checksums`. Each migration commits its SQL and checksum together under a transaction-scoped advisory lock. All replicas must use the same application schema and release. Set `HARNESS_AUTO_MIGRATE=false` on runtime replicas. They need read access to `schema_migrations`. Reserve ledger and scheduler gate writes for the owner.

For a database with the complete 0051 or 0052 history, schedule an offline cutover. The Helm hook and automatic startup will refuse the old ledger.

1. Drain API, workers, schedulers, artifact cleaners and database clients. Block reconnects. Pause external actions, reconcile reservations and retain unknown outcomes for inspection. Back up the database, roles and artifacts together. Use a dedicated backup identity with access to every row under forced row security. Restore a full dump to an isolated database and verify it before cutover. A data-only import can break cyclic references. Restoring historical dumps may need DBA assistance to recreate the legacy function setting for `app.tenant_id`.
2. Use the schema and object owner on the primary with database CREATE permission for a reference schema. Remove compatibility entries from the login search path. Run `harness migrate --adopt-baseline`. This verifies the ordered history, adds four indexes for 0051, removes the historical views and two writer triggers, forces row security on `memory_outcomes` and verifies the resulting catalog against a temporary installation. Budget for index space, WAL and replica catch-up. A lock wait over five seconds or a failed validation rolls back the conversion. Older databases must first reach 0051 with the matching historical release. Never edit the ledger to bypass a failure.
3. Run `harness doctor -checks db,migrations` with the runtime identity. Verify tenant isolation, open Works, reservations, actions, pending notifications and scheduler readiness before resuming traffic. For rollback across the baseline, stop all clients, restore the pre-cutover backup to a separate database and deploy its matching binaries. Reconcile writes and external effects since the backup before switching traffic. Keep the upgraded database for reconciliation.

Monitor `harness_db_pool_connections`, `harness_db_pool_limit`, `harness_db_pool_wait_seconds` and `harness_db_pool_canceled_acquires` on each replica. Pool limits add up across replicas. Resume [serving pool operations](../plugins/sre/OPERATIONS.zh-CN.md#启用分池扩容) only after all dispatchers have upgraded. Serving scale executor v5 requires new approvals for pending v4 plans. Inspect dispatched effects first.

`GET /api/incident-metrics` separates publication, remediation, prediction coverage, independent review coverage, inconclusive and overturned conclusions. Submit 1–20 explicit `items` to `POST /api/works/{id}/improvements`. Omit the field to derive tasks from a report. Empty and null lists are rejected. A case-only title retry reuses the original receipt if all other fields match. High priority or R2/R3 improvements need an owner, a future due date and a machine goal. Use `reassign` on open follow-ups or `reopen` on closed ones with `payload.assignment` containing `generation`, `owner` and `due`. Both commands require operator and approver roles, `If-Match` and an idempotency key. Overdue and reopened items require a different owner.

#### Retiring the last compensation scheduler

Install [the Kubernetes retirement gate](../deploy/k8s/compensation-retirement-gate.yaml) and reserve a current scheduler while outstanding compensations settle. Create a StatefulSet named `harness-compensation-scheduler` in `sre-harness` using the Pod template of a current scheduler with compensation processing enabled. Use its headless Service of the same name, the selector `app: harness-compensation-scheduler`, and the `OnDelete` update strategy. Wait for ordinal zero to be Ready. The policy protects that replica and permits positive replica counts.

Prepare the `harness-compensation-retirement` Secret with a `database-url` for a dedicated PostgreSQL login on the canonical schema. The approval function requires a Read Committed transaction with no tenant scope. Grant the login only `EXECUTE` on `approve_compensation_scheduler_retirement()` in addition to schema and database access. Create [the retirement Job](../deploy/k8s/compensation-retirement-job.yaml) with the current image when requesting the final shutdown. It waits through approval, execution, and manual reconciliation. PostgreSQL approves retirement and closes admission of new guarded compensations in the same transaction. The Job publishes approval to the Kubernetes policy, which then permits the final scale-to-zero or deletion. Keep ConfigMap write access restricted to the Job and platform administrators.

The gate covers Kubernetes admission for voluntary scale-down, deletion, eviction, and changes to the retained scheduler template. An unexpected node or process outage still depends on replica replacement. After restoring a compatible release, finish or remove the retirement Jobs, restore the ConfigMap's `approved: "false"` value, and verify the reserved scheduler is Ready before reopening compensation admission with `UPDATE compensation_scheduler_gate SET retirement_approved = FALSE WHERE id` as the migration owner.

## Production control plane

All triggers enter the durable event inbox before Work creation. Update HTTP producers to `schema_version=2` and `source_id` before cutover. Remove `HARNESS_WORK_ENGINE_ENABLED`, `HARNESS_EVENT_SHADOW_MODE` and `HARNESS_TRIGGER_MIRROR`. Old passive settings prevent startup. For read-only rollout set `HARNESS_ACTIONS_ENABLED=false`. Production dispatch still requires policy, approvals and scope checks. Security defaults to `enforce`. The `shadow` setting also enforces denials.

For separate local databases, stop writes, verify backups and run `harness local merge -out NEW_DIR`. Unset `HARNESS_CONTROLPLANE_DB` before starting from the new directory. Retain the original directory and matching binary for rollback.

- **Deployment gate.** `HARNESS_DEPLOYMENT_TIER=local|staging|production`.
  `harness validate-config --tier production` evaluates the flags against the
  tier without connecting to anything and derives the rollout stage
  (G0 refused, G2 read-only, G3 dry-run, G4 bounded production,
  G5 scoped automation). A production deployment missing a safeguard (custom
  policy, audit sink, known-target and distinct-approver checks, an action
  allow-list and scope, healthy required sources) is refused or runs in
  *investigation mode* with actions withheld. `harness doctor` checks a
  running deployment; `harness release-gate` compares two attestations;
  `GET /api/governance/attestation` serves the current one, including the
  same whole-service `release_version` reported by `GET /api/service`.
- **Cluster-wide admission.** Model-run concurrency slots use transactional
  reservations, so replicas cannot oversubscribe; reservations are fenced,
  idempotent per stage and reaped (renewed when the run is really in flight).
  Weighted tenant fairness, priority aging, reserved critical capacity,
  admission deadlines and load shedding for batch queues. Run terminal events
  wake the owning Work at once; polling and the reconciler remain the safety
  net.
- **Observability Query Broker.** A tenant-scoped Source Catalog (endpoints
  and credentials are operator-owned references), Prometheus/VictoriaMetrics/
  Mimir, Loki, Tempo, Jaeger and change-ledger providers, scope and budget
  checks, circuit breakers, caching, redaction, prompt-injection flagging,
  artifact storage and an audit trail. Results are `ok|partial|empty|stale|
  unavailable|unauthorized|denied`; only a complete bundle can support a
  "healthy" statement. Semantic tools: `sre.service_health`,
  `sre.latency_diagnose`, `sre.error_diagnose`, `sre.dependency_health`,
  `sre.gpu_health`, `sre.inference_health`, `sre.change_correlation`.
- **Action safety.** Resource identity (aliases share one lock; a recreated
  resource invalidates old approvals), descriptor contract hashing, unknown
  effects block further writes to the target, dry-run / allow-list / scope /
  strict pre-authorization, break-glass with incident reference, expiry and a
  second-person review, and `actiontest.Certify` for executor contracts.
- **World quality.** Collector health, source authority and conflict
  detection fail closed for production actions; stale facts are kept, never
  deleted.
- **Work graph.** Child Works inside the parent's ceiling, dependency edges
  with atomic cycle rejection, a `children` stage, cancellation cascade,
  structured agent findings validated against the evidence ledger (independent
  evidence, no majority vote), a runbook registry, Improvement Works from
  postmortems and an intent router.
- **Events and protocol.** A versioned event envelope, signed sources,
  late-event handling, recorded correlation decisions and topology-assisted
  leads. A stable event contract (`?protocol=1`), a unified
  `/api/works/{id}/view`, and a Go SDK with a resumable `Subscribe`.
  Events, pages and snapshots declare schema, contract and minimum reader
  versions. The SDK reads legacy v1 data, but stops on incompatible versions,
  malformed frames or sequence gaps without advancing the last valid cursor.
  A terminal subscription drains through the captured snapshot's `LastSeq`
  before closing; audit events appended after that boundary need a new
  subscription.
  The service is released and upgraded as one unit; clients do not select
  capability generations through URLs. The Run relay checkpoints each
  published prefix; cursor writes recheck lease expiry after acquiring the
  row lock and cannot move backwards. Sinks renew before retrying; external
  delivery remains at least once.
- **Persistent recovery and delivery.** The Go Work SDK, CLI, Desktop and Web
  clients persist cursors by server, tenant, principal, stream and resource;
  cursors advance only after event handling commits and reject regressions or
  conflicting events at the same sequence. The Work Outbox commits with the
  state change, while an independent Publisher distributes wake-ups through a
  message broker with retry backoff and polling as the fallback. Optional
  source reconciliation uses database checkpoints with fencing tokens,
  heartbeats and lease-expiry takeover; recovered events reuse the common
  Ingestor for deduplication and correlation, and a partially failed page never
  advances its cursor.
- **Event-window evidence.** An absence objective declares its authoritative
  source IDs in `event.sources`. Configure an explicit tenant allowlist and
  an HTTPS `history` endpoint under `work.event_sources.<source>`, with
  `token_env` or `token_file` and an optional `ca_file`. The endpoint accepts
  a GET with `tenant_id`, `source`, `cursor` and `limit`. Each response
  echoes the tenant and source, returns normalized `events` with occurrence
  timestamps, and advances `next_cursor` after each non-empty page. A terminal
  `high_watermark` can attest a `closed_window` with RFC 3339 `from` and
  `through` when the consumed cursor prefix includes the complete interval
  for the source and tenant. Heartbeats and empty pages supply no evidence on
  their own. Absence is dated at the latest common covered point within
  `freshness` (one minute by default), with observed events in the more recent
  tail also checked. A failed source poll clears the coverage until the
  source seals another window. Gaps, later arrivals within a sealed interval
  and deleted records invalidate proof for the affected window.
- **AI infrastructure.** UUID-based GPU identity (replacement and MIG
  changes), ECC/NVLink/PCIe signals, TPOT/E2E/cache/prefill/decode signals,
  prefill/decode diagnosis, guarded `serving.scale_prefill|decode`, a cost
  model, and an S3/MinIO artifact store.
- **Rule-as-code.** `monitoring.rule_validate`, `monitoring.rule_propose` (R0)
  and `monitoring.apply_via_gitops` (R2, pull request only).

Schema changes are append-only migrations for PostgreSQL and SQLite. CI, the
deterministic bench cases and the load budget live in `.github/workflows` and
`bench/`.

## Orchestration

The Work control plane owns long-lived goals; the same kernel owns their Runs, Steps and Attempts. Work-owned Runs, including flow descendants, investigate through read-only tools. Production changes go through Action Runtime, which binds policy, approval and dispatch to the current Work generation. Run reservation, owner linking and activation retain separate durable recovery boundaries.

Templates may set `repeat_from` to a wait stage. After the machine goal passes its observation window, the control plane atomically records the completed generation's Outcome, increments the generation and installs the next wait. Lifetime Run, Action and cost budgets remain cumulative. `inference-continuous` supplies this pattern for inference TTFT events; each new generation needs its own approval. Unknown effects use read-only inspection and fall back to manual recovery. The automated WorkBench scenario in `internal/workbench/testdata/sglang-continuous.json` uses scripted metrics and an isolated executor for repeatable control-plane regression.

The `inference-incident` template runs a required Mitigation child Work and an optional, read-only RCA child Work concurrently. The caller supplies a machine recovery goal; Mitigation inherits it explicitly through `inherit_success`, while the parent independently verifies the same goal. Recovery and root-cause adjudication remain independent: RCA can continue while verified recovery stands on its own.

Decision Adjudicator v3 canonicalizes inputs and revalidates current ledger evidence before API, scorecard and postmortem consumption. Historical v2 decisions enter current semantics through replay and re-adjudication. Pause scheduling and decision writes, drain older workers, upgrade consumers and workers together, then resume. Rollback retains readers for existing v3 records. Pause repeating Works before rolling back to a version that does not understand `repeat_from`.

### The SRE lifecycle loop

```text
Observe → Evaluate Goal → Decide → Plan / Replan → Durable Run
       → Safe Action → Inspect → Outcome → Memory / Improvement → Wait
```

- **Mitigation and RCA are independent**: separate child Works isolate production recovery from read-only analysis. Machine Outcome verifies recovery while DecisionVerdict expresses root cause, avoiding both “tool succeeded, therefore recovered” and “root cause found, therefore recovered.”
- **One factual foundation**: Postmortem, WorkEval, API and UI consume the same DecisionVerdict, Action Ledger and Outcome. Models organize language rather than inventing conclusions outside the ledger.
- **Improvements close on evidence**: Improvement Works link incidents to remediation and evaluate real effects through rule tests, stable SLOs, capacity targets or effective configuration.
- **Low-cost continuous operation**: waiting, timers, state checks and observation windows do not call a model. A new Run starts only when reasoning, replanning or remediation is needed.
- **Domain capabilities stay outside the kernel**: SRE, GPU, inference serving, observability sources and Action Adapters extend the runtime through Work Templates, Decision Profiles and Plugins.

### Orchestration DSL

A profile can set `strategy: "flow"` and embed a `flow` graph. The DSL compiles to the existing step engine: the parent run only coordinates, while agent / tool / subflow nodes become child runs, so leases, fences, approvals, the effect ledger and checkpoint recovery are reused. Parallelism is carried by child runs and joined by a `join` node; a child inherits the parent profile and can only narrow its tools and permissions.

```yaml
strategy: flow
tools: [demo.metrics, demo.restart]
max_steps: 40
flow:
  version: 1
  entry: triage
  limits: {max_steps: 20, max_children: 4, max_total_runs: 8, max_depth: 2}
  nodes:
    - id: triage
      type: agent
      role: triage
      tools: [demo.metrics]
      next: [{to: finish}]
    - id: finish
      type: end
      output: "${nodes.triage.output}"
```

Node types: `agent` / `tool` / `subflow` / `parallel` / `join` / `approval` / `input` / `loop` / `end`. `GET /api/runs/{id}/flow` returns node and child-run state; the `provide_input` command answers an `input` node.

### Generated plans

The desktop client does not ask you to choose a profile. An auto session starts with a durable **plan step**: the planner LLM submits a flow DSL through `submit_flow`; the server compiles it, runs a static safety/budget analysis, repairs malformed plans, and pins the plan as an artifact. A generated plan with side effects (or an R2/R3 tool) gets a **plan review** step whose approval binds the plan hash; changing the graph, inputs or tool set invalidates the approval. Only then is the flow step appended. If the model cannot produce a valid plan, the runtime falls back to an explicitly configured runbook or ReAct. Generated plans, flow nodes, child runs, approvals and input gates are rendered in the conversation.

The planner treats its own inputs as untrusted: the goal, session history, capability lines and a failed attempt's node outputs are enclosed in `<<<DATA>>>` boundaries with chat-template tokens neutralized, and tool descriptions (which come from plugins and tenant MCP servers) that look like injected instructions are withheld from both the prompt and the tool schemas. Any such finding is recorded on the plan and forces a plan review of a generated flow, even with `HARNESS_PLAN_APPROVAL=never`. When a generated flow fails, the run is not failed straight away: up to `HARNESS_PLAN_MAX_REPLANS` times the planner is called again with the failure, the nodes that ran and the side effects that completed, and the new plan runs as a new flow generation (fresh state and child runs; the failed generation stays for audit, and its approvals do not carry over because the plan hash binds the generation).

Plans improve from earlier runs. A run that completes on a model-generated flow (not a fallback, no injection flag, not rejected, not disputed, not marked wrong) is distilled into a *plan exemplar* memory (scoped to the service, deduplicated by content) that follows the normal memory lifecycle; the planner is shown the closest APPROVED exemplars and reasoning patterns for the goal and services, as untrusted data. Each run records plan metrics (repairs, fallback, replans, review requested/rejected, injection, cache hit), and the canary and candidate gates compare fallback, repair, replan, rejection, success and injection rates against the baseline. Routing tries a hint, the requested mode and named actions, then the regex lists, then a classifier (an n-gram kNN over labelled example goals by default, or an embedding classifier; set `ClassifierFirst` to consult it before the regexes). Every generated or fallback flow is dry-run with simulated successful children before approval: a flow that cannot complete its default path within its own limits is repaired, and side-effect nodes reached without a prior approval are flagged. The plan review carries a readable summary, ordered steps, risks, the dry-run path, and a diff against the previous generation (replan) or the fallback runbook. Agent nodes without pinned tools are pinned to the read-only tools so their risk is not assumed to be the highest. Token estimates use a typical output size, with the worst case reported alongside. Plans without replan or injection flags are cached per tenant and inputs, and a cache hit is re-validated against the current tool catalog. A profile's `planner` section can tighten (never loosen) these settings per tenant: model alias or ladder, approval mode, node/call/token/repair/replan limits, and fallback rules by service or goal pattern.

## Agent runtime

How a single agent run stays bounded, fast and contained.

### Agent loop safeguards

- **Run budget**: the kernel reads the run's model usage before each reasoning step. At 80% of `HARNESS_RUN_MAX_COST_USD` / `HARNESS_RUN_MAX_TOKENS` (or the profile's tighter `run_limits.max_cost_usd` / `max_tokens`) the model gets a `[kernel notice]` and a conclude-now instruction; at 100% the kernel writes the final answer itself (`stopped` in the result: the hypotheses and last tool results so far, marked UNVERIFIED) and skips the review. The gateway can refuse the next reservation earlier.
- **Parallel read-only calls**: when one response asks for several tools, the extra calls run together with the first in a kernel-owned `harness.parallel` step (hidden from the model, refused if it calls it) when each is registered, visible, allowed without approval, read-only and not a repeat; at most `max_parallel_tools`. Each call becomes its own observation (`obs:step<N>.<K>`), and a call that fails or changed since planning fails alone. Calls left out (side effects, approval needed, duplicates) are listed in the step summary as `deferred_not_run`; side-effecting calls always go one at a time through the approval gate.
- **Tool errors as observations**: a read-only call that fails permanently (bad arguments, missing resource, permission) becomes an `outcome=error` observation the agent can adapt to instead of failing the run; transient (retryable) errors still retry the step, and side-effecting calls keep the unknown-effect handling.
- **Repair feedback**: an unusable response (no parseable tool call, schema-invalid arguments, an invalid decision, an unknown tool) is sent back to the model as a `[correction]` naming the problem (and the available tools) up to twice per attempt before the step retries; repairs are recorded in the step summary.
- **Loop and stall guard**: an identical call (tool and canonical arguments) that already ran `max_repeats` times, or that was denied, rejected or expired, is not run again: it is recorded as a skipped step whose reason points to the earlier result. After `stall_steps` tool results without new content (repeats, errors, identical output) the agent is told to change approach; after twice that, a further tool call is replaced by a kernel conclusion.
- Profiles set these per agent under `run_limits` (`max_cost_usd`, `max_tokens`, `max_repeats`, `stall_steps`, `max_parallel_tools`); they can only tighten the process settings.

### Agent loop performance

- **Context rebuild**: each reasoning step rebuilds its context from the run history, which keeps retries deterministic. Artifacts are immutable, so the worker caches the ones it writes and reads (LRU, `HARNESS_ARTIFACT_CACHE_BYTES`); a step reads only what is new. Steps of a run already chain inside one worker (up to 20 before handing back to the queue).
- **Prompt cache**: the history section only grows between steps, so the request marks a cache breakpoint at its end (in addition to the system/tool prefix); the ledger, notices and instruction follow it. Providers with automatic prefix caching ignore the marker.
- **Tool selection**: with more than `HARNESS_TOOL_TOP_K` visible tools the model sees a stable subset per run — tools used or loaded in the run, builtins, tools named in the request, then the best word matches with the request — and a `[more tools]` list of the rest, which it loads with `harness.load_tools`. The choice does not change from step to step, so the cached prefix stays valid; any visible tool is still accepted.
- **Model routing**: with `HARNESS_MODEL_ROUTINE_ALIAS` / `HARNESS_MODEL_ESCALATED_ALIAS` the first analysis, likely or forced conclusions, stalls, the step after a rejected conclusion and repairs use the escalated alias, the other steps the routine one (`model_tier` in the step summary). A flow node's own alias takes precedence.
- **Adaptive stop**: when the ledger settles (a VERIFIED hypothesis at ≥ 0.8 and no competing hypothesis open) the agent is advised to conclude, before the step budget or the stall guard would intervene.
- **Token-budget compaction**: besides every N tool steps, history is compacted when the uncompacted results exceed `HARNESS_COMPACT_TOKENS` (then all but the newest result are folded). The default compactor (`deterministic-v2`) writes one line per result led by its citable ref and renders large JSON objects as their top-level fields; compacted refs, including batch parts, stay citable.
- **Speculative read-only calls** (`HARNESS_SPECULATIVE_TOOLS`): after stream validation and accounting, a call that is visible, read-only, allowed without approval and not a repeat starts at once; the tool step that runs the same call (same version, risk and arguments) takes the result. Unused results expire after two minutes; side-effecting calls are never started early.
- **Observability**: every step summary carries `timings_ms` (queue, context, model, review, tool), exported as `harness_step_phase_seconds{kind,phase}` together with commit time; `harness_agent_loop_events_total{event}` counts repairs, loop guards, notices, batches, convergence, routing, compaction, speculation and artifact-cache hits. The run result carries `loop` (steps, model requests, tokens, cost).

### Sandbox

`harness.sandbox.exec` runs a command (`command` for `sh -c`, or `argv`) in the run's sandbox: input `files` are written into `/workspace`, which persists across the run's calls and is never shared with another run or tenant, and the listed `outputs` are returned with exit code, stdout and stderr. It is for computing over data the agent already has; production changes still go through typed tools and approval.

- **Safety floor**: no harness environment or credentials (only variables the request sets), network `none`, read-only root file system, non-root user, all capabilities dropped, `no-new-privileges`, CPU / memory / process / time / output limits. Workspace files are read and written through `os.Root`, so a symlink planted by the command cannot reach host files. Results are untrusted (T4) and the tool is R0, so it needs no approval; it is never started speculatively.
- **Backends** (`sandbox` plugin kind): `container` runs a fresh docker or podman container per call (`extra_args: [--runtime=runsc]` for gVisor). The server enables it with `sandbox: {name: container, config: {...}}` (see `deploy/harness.example.yaml`); the desktop runtime with `HARNESS_SANDBOX_RUNTIME=docker|podman` and optional `HARNESS_SANDBOX_IMAGE` (default `python:3.12-alpine`). Workspaces untouched for `workspace_ttl` (24h) are removed. When the harness itself runs in a container, `root` must be a path the container daemon can mount.
- **MCP stdio servers** no longer inherit the harness environment: they get basic variables (`PATH`, `HOME`, locale, temp directory) plus their configured `env`; a bare `KEY` in an operator's config passes that variable through, which tenant-installed servers cannot do.

## Memory

What the agent remembers, for how long, and how memories are kept current.

### Memory tiers

| Tier | Lifetime | What it holds | Written by |
|---|---|---|---|
| Working | one run | the agent's notes: established facts, constraints, what is left to check; plus the hypothesis ledger | `notes` with scope `run` |
| Short-term | one conversation (branch) | the last `HARNESS_SHORT_TERM_MESSAGES` messages verbatim, a digest of older turns, and session notes | `notes` with scope `session` |
| Long-term | the tenant | incidents, remediations, reasoning patterns, plan exemplars, proposed facts (organization / service / incident scopes) | the consolidator, operators, `notes` with scope `long_term` (as CANDIDATE) |
| Personal | one user | stable preferences of the user who started the run (language, format, defaults) | `notes` with scope `user`, or the user via `/api/me/memories` |

- **Notes**: the agent writes memory in its `THOUGHT` line or its conclusion as `"notes":[{"key","value","scope"}]`; writing a key again updates it, an empty value deletes it. The kernel rebuilds notes from the stored decisions, so they survive retries and compaction, and renders them in a `[working memory]` section inside a data boundary. A tier holds at most 24 notes of 500 characters.
- **Short-term**: the session notes after a run are stored in its result (`memory.session`); the next turn on the same branch starts from the latest completed turn's notes, so a forked branch sees only its own history.
- **Personal**: when a user-started run completes, its `user` notes create, reinforce, revise or revoke that user's memory for each key (`pref:<key>`, APPROVED, `restricted`). Owner-scoped semantic preferences use a separate publishing path; other memories cannot use it to bypass machine verification and human approval. Personal memory is rendered in an `[about the user]` section only for that user's runs; shared retrieval and other users never see it. A preference never authorizes an action. Users manage theirs with `GET /api/me/memories`, `PUT|DELETE /api/me/memories/{key}`.
- **Long-term from the agent**: `long_term` notes of a completed, undisputed run become CANDIDATE memories with subject `note:<key>`. A trusted machine principal writes an immutable verification record for a pinned version through `/verify` and moves it to VERIFIED; an approver then publishes it as APPROVED through `/approve` with `expected_version`. Semantic memories can be recalled as VERIFIED or APPROVED, while procedural memories require APPROVED. CONTESTED, STALE, REVOKED and SUPERSEDED memories are excluded from recall.

### Updating memory

- **Reinforcement instead of duplicates**: writing the same content again in the same scope, or a near-identical memory with the same subject (embedding cosine ≥ 0.95, or token overlap ≥ 0.85 without a comparable embedding) that is at least as validated, counts a reinforcement on the existing memory (`reinforcements`, `last_reinforced_at`, merged `source_refs`) when it comes from a new source. Reinforced memories rank slightly higher (up to ×1.3).
- **Revisions**: `PATCH /api/memories/{id}` (approver; `expected_version`, `title` and/or `content`, `reason`) writes a new version with redaction, poison checks, embeddings and search terms regenerated. Governed memory revisions re-enter CANDIDATE without inheriting earlier verification or approval; personal semantic preferences remain on the owner publishing path. Earlier versions stay in `agent_memory_versions` for audit, but pinned versions are checked against the current version before entering context.
- **Access and relationships**: Get, List, Search, Personal and pinned-version reads enforce tenant and ACL filters before ranking or truncation; empty ACLs and missing principals deny access by default. Conflict and supersession relationships are explicit and checked for version, tenant and cycles. Feedback-driven consolidation remains idempotent.

### Memory curation

Long-term memory rots: duplicates pile up, facts change, lessons get refuted, entries go unused. The curator (`internal/curate`) is an offline pass in the spirit of "dreaming", built to be safe in operations:

- **It only proposes.** A suggestion says which memories to set aside and why; an approver applies or dismisses it (`POST /api/memory/curation/{id}/decide`, approver role). Nothing changes before that. Applying marks memories STALE; restoration requires new evidence, fresh machine verification and the approval required by memory type. The CLI cannot directly republish them. If a memory in a suggestion was edited after it was made, applying fails with `proposal_outdated` and changes nothing.
- **It writes no text.** It never drafts, merges or rewrites a memory, so a poisoned run cannot get its words into memory through this path.
- **Evidence is the run record.** Signals, strongest first: `refuted_by_history` (at least 2 later runs about the same service whose independent verification was SUPPORTED refuted the lesson, none confirmed it; runs without a SUPPORTED verdict do not count), `superseded_fact` (same scope and wording, different figures, a newer memory), `duplicate` (token similarity ≥ 85% in one scope; the better-validated, more recent one stays), `unused` (not created, changed, reinforced or retrieved for 90 days). A memory appears in its strongest finding only. Personal memory is never examined.
- **Idempotent.** A finding is keyed by signal and exact memory versions: it is proposed once, and a dismissed one returns only when a memory in it changes. One pass is capped at 50 proposals.
- **Triggering.** `POST /api/memory/curation/run` (operator), `harness memory curate`, the desktop **Memory → Learned by the agent → Check memories now**, and, in local mode, a pass one minute after start and then every `HARNESS_CURATE_INTERVAL` (default 24h; `off` disables). The team server has no tenant scheduler, so it runs on demand. Proposals live in `memory_curation_proposals` (row-level security, JSON objects in the local store).

### Memory search

Pinned memories and historical `harness.memory_search` results are checked again before model context assembly: tenant, ACL, current version, lifecycle, expiry, environment and data class must still permit recall. Personal pins additionally require the Run's user owner. Original artifacts remain immutable audit records; historical summaries and notes always remain untrusted context. Current Works, Evidence, DecisionVerdicts and Outcomes remain the authoritative facts.

- **Past-run search**: `harness.run_search` (R0, `query`, optional `service`, `status`, `limit` ≤ 10) searches finished runs — what was asked, the conclusion and the hypotheses — so an agent can find how an earlier investigation ended even if nobody promoted it to a memory. It sees the caller's own chats and non-user runs (triggers, schedules, Works), never another user's chats, skips child runs of a flow and the calling run itself, redacts secrets, and labels results as history rather than evidence. It scans the most recent finished runs (300 by default, 6 s budget) with cached text and says when it was cut short; a database full-text index would lift the bound.

- **Search during the run**: the first reasoning step sees the memories retrieved for the goal. `harness.memory_search` (R0, `query`, optional `service` and `top_k` ≤ 10) runs the same pipeline (hard filters, full-text, vector and dependency branches, RRF, trust and profile exclusions, conflict resolution) with what the agent has learned since: a hypothesis, an error message, a component. Hits are returned as past experience to verify, with their `memory:<id>@<v>` refs; those refs are citable and reach the independent verifier as memory evidence. The stall notice suggests a search when the tool is visible.
- **Model embeddings**: the `http` embedder calls any OpenAI-compatible `/embeddings` endpoint (`base_url`, `model`, `api_key_env`, `dimensions`, `timeout`) with a small query cache; when it fails, retrieval runs without its vector branch. Vector identity is the complete `(model, version, dimensions)` descriptor; vectors with different descriptors are never compared or deduplicated. After a switch, the consolidator's indexer (`index`, default on; `index_batch`, default 50) rebuilds vectors in batches, APPROVED memories first.
- **Context boundaries**: the title and content of every pinned memory, including personal preferences and plans, are enclosed in a separate untrusted `<<<DATA>>>` boundary. Forged closing markers and chat-template control tokens are neutralized, and injection indicators are recorded in the PromptManifest. The manifest also records lifecycle, data class, environment, applicability, verification references and the embedding descriptor, but never ACL principals.
- **Chinese, Japanese and Korean text**: tokenization turns CJK runs into overlapping character bigrams, so full-text search (Postgres stores them in `search_terms`, part of `search_tsv`), the local store's matching and the hashing embedder (`hash-uni-bigram-v2`) find CJK fragments without a word segmenter. The indexer fills in terms for memories with missing search terms.
- **Local full-text recall** orders tenant matches by update time and then ID, both descending, before applying the 10,000-candidate scan budget. A further match sets the truncation flag when coverage is requested. The store checks access and eligibility before ranking. A frequent term can require SQLite to sort more index matches than it returns.

## Reasoning quality

The agent's explicit decision trace (plan, hypotheses with confidence, verification) is scored, reused and improved. Scores derive from durable ledgers and inspectable citations, never from provider-hidden reasoning.

- **Measure**: every finished run is scored by the consolidator (and rescored when feedback arrives). The score covers calibration (Brier score of hypotheses that ended VERIFIED/REFUTED), evidence grounding, redundant tool calls, steps to the first verdict, the conclusion verdict and a composite quality. Offline replays are scored the same way, and the release gate fails a candidate whose calibration, grounding, redundancy or quality regresses on the holdout split.
- **Citation check**: every observation header carries its ref (`obs:step<N>`), as do evidence (`kv:<key>@<v>`) and memories (`memory:<id>@<v>`). The kernel resolves each citation in `supports`, `refutes` and `evidence_refs` against what that request showed the model (aliases such as `obs:4`, `obs:<tool>` or an offload handle map to the canonical form). A citation that names nothing shown is stored as `unresolved:<text>` and does not count as grounding. A hypothesis settled without a resolved citation is an unsupported verdict, and a VERIFIED conclusion where neither the verification nor any verified hypothesis cites a resolved item is self-declared: it is scored and counted as unverified, does not count as success and is not distilled. Citation validity and the unsupported-verdict and unsupported-conclusion rates are summarized, gated in releases and canaries, and drive a `citation` playbook hint in the improvement loop.
- **Independent verification and backtracking**: a final task conclusion is checked by a verifier that did not write it. A rule layer (always on) requires every VERIFIED/REFUTED claim to cite evidence that exists, does not accept a failed tool call or a memory alone as evidence, and requires a VERIFIED conclusion to have at least one supported verified claim; an optional model judge (`HARNESS_VERIFIER_MODEL_ALIAS`, its own prompt, no agent history) decides per claim whether the cited evidence supports, contradicts or does not settle it. A conclusion that is not SUPPORTED is handed back to the agent through a kernel-owned `harness.conclusion_review` step (hidden from the model, refused when the model calls it) up to `HARNESS_REASONING_MAX_BACKTRACKS` times; its hypotheses show as CHALLENGED in the ledger. Otherwise the run completes with the report in `independent_verification`, and an unaccepted answer is marked as such. Scoring takes the independent verdict over the agent's own: a contradicted or insufficient conclusion is not a success and is not distilled.
- **Multiple hypotheses and self-consistency**: while investigating, the agent lists its competing hypotheses (id, status, probability) in the THOUGHT line; the kernel rebuilds a hypothesis ledger from the run's decisions and shows it every step, so the agent discriminates between open hypotheses and returns to the next one when the first is refuted. With `HARNESS_REASONING_SAMPLES` > 1 a final task conclusion is sampled that many times and the largest cluster of agreeing conclusions wins; agreement below `HARNESS_REASONING_MIN_AGREEMENT` counts as insufficient and triggers the review.
- **Post-hoc calibration**: each run records its hypotheses' first stated confidence and how they settled (the independent verdict decides when there is one). An isotonic calibrator per tenant profile is fitted from recent runs (independently judged forecasts preferred); the kernel stores the calibrated confidence next to the stated one, shows the model how often its stated confidences held, and the summary reports ECE and the calibrated Brier score; a rising ECE or contradiction rate fails the gate.
- **Induced playbook**: with `inducer_model_alias` on the `reasoning_improver` job, the improver shows a model the digests of the weakest runs (hypotheses and how they settled, tools, verifier objections; no raw tool output) and asks for general guidance lines. Lines that name resources or runs, look like instructions, weaken approvals, review, verification or trust rules, or repeat existing lines are rejected; template guidance is the fallback. The candidate still goes through the holdout gate, approval by someone other than the proposer, and the canary.
- **Reuse**: completed, undisputed runs with a VERIFIED conclusion are distilled into *reasoning patterns*: procedural memories listing the hypotheses checked in order, their verdicts and the tools used until the first verdict. They follow the normal memory lifecycle (CANDIDATE → machine verification as VERIFIED → human approval as APPROVED), so an operator approves every pattern. Each memory's success rate and Wilson lower bound are measured from the runs that retrieved it.
- **Pattern effectiveness**: a pattern is judged against the baseline success rate of the same service (runs that did not see it), not an absolute rate. Explicit citations (`memory:<id>` in evidence or hypothesis refs) decide once there are enough of them. Patterns significantly and materially worse than the baseline are excluded. Excluded patterns are still shown to a small, deterministic share of runs (`reasoning.pattern_probe_rate`, at most 0.2) and are reinstated when those runs reach the baseline. Stale entries are pruned, and the list keeps the strongest cases when it hits its 500-entry limit. Operators can propose an exclusion or reinstatement by hand.
- **Trace structure**: hypotheses carry a stable `id` used for deduplication across rewording. Confidence coverage and the structured share are measured, gated and diagnosed; a settled hypothesis without a confidence counts as a 0.5 forecast.
- **Improve**: the `reasoning_improver` job (or `POST /api/reasoning/improve`) diagnoses weak dimensions and underperforming APPROVED patterns. It proposes a profile candidate that changes only `reasoning.playbook` (fixed, domain-free guidance; at most 2,000 characters, poison-checked, rendered before the trust rules) and `reasoning.patterns_excluded`. Runs behind holdout cases are excluded from the diagnosis. The candidate goes through the existing pipeline: holdout gate, approval by a human other than the proposer, canary with automatic rollback. The canary monitor also rolls back when the canary's reasoning regresses against the control group (default on, at least 20 scored runs per side). The loop never approves, canaries or promotes, and proposes one change at a time.
- **Retention**: reasoning scores are kept for `reasoning_retention` (default 90 days) by the `retention` job.
- **APIs**: `GET /api/reasoning/summary`, `GET /api/reasoning/runs/{run_id}`, `GET /api/reasoning/patterns`, `POST /api/reasoning/patterns/{memory_id}/exclude|reinstate` (operator), `POST /api/reasoning/improve` (admin). The desktop runtime scores and distills the same way and improves only on demand.

## Triggers, policy rules and the action loop

- **Triggers** (`triggers:`): `POST /api/triggers/{name}` turns webhooks (Alertmanager, Grafana, PagerDuty, CI, …) into runs. Items fan out, `filter` drops noise, `resolve` events only attach evidence. Duplicates within the dedup window are injected into the open run as evidence instead of starting a new one; deduplication is shared through the database, so replicas agree. Optional HMAC signatures (`X-Harness-Signature: sha256=…`) and per-trigger rate limits. `schedule:` triggers create one run per interval across scheduler replicas.
- **Rule-based policy** (`policy: {name: rules}`): matchers over tool, source, labels, risk, environment, target, arguments, time windows, rate and blast radius. The strictest matching rule decides; the framework floor always applies. The environment is resolved per call and bound into the action intent.
- **Time and environment context**: runs carry a pinned `now`, incident window, services and labels (`context` on `POST /api/runs`, or rendered by a trigger). `context_provider` plugins add topology, ownership and recent changes once per run; facts are pinned for replay and rendered as untrusted data. Tools with `time_args` get the window filled in when the model leaves it out.
- **Verify and compensate** (`tool_overlays.<tool>.lifecycle`): after a side effect the kernel polls the verify tool until `expect` holds. A refuted action proposes the compensation, which always waits for approval.
- **Large outputs**: oversized tool results become a `tool-output` artifact plus a structured summary (log levels, time range, frequent templates; JSON shape and numeric stats). The model queries the rest with `harness.artifact_query` (head, tail, lines, grep, JSON path, time range).
- **Untrusted output**: every tool result, operator evidence block and compacted summary is enclosed in a content-derived `<<<DATA id=…>>>` boundary that the content cannot close; chat-template control tokens are neutralized and instruction-like text (the memory poisoning patterns) is flagged `injection_suspected` in the prompt, the observation and the prompt manifest. Content is never dropped, only marked. Compaction keeps offload handles, verification verdicts and these flags outside the excerpt limit.
- **Routing**: when planning fails, the goal-context hint, the model's requested mode, configured patterns and side-effecting tools named in the goal decide between the fallback flow and ReAct.

The desktop runtime reads the same sections (`policy`, `triggers`, `context_providers`, `tool_overlays`) from `harness.local.json` in its data directory, or from `HARNESS_LOCAL_CONFIG`.

## Continuous Works

A **Work** is a durable goal that spans many runs: events are deduplicated and correlated into Works, durable watches wait for events and timers, actions are planned against a bitemporal world state, held for approval bound to an intent hash, dispatched ledger-first and never replayed blindly, and a Work only succeeds with a verified outcome (metrics, world state, events or a human). `HARNESS_ACTIONS_ENABLED` controls Action Runtime availability. Production dispatch still requires the governance gate, policy, approvals, target checks, allowlist and scope. Templates and correlation rules live under `work:` in the config file (`harness.local.json` on the desktop); `work_extension` plugins add action executors and metric sources. Run `scripts/work/demo.sh` for an offline end-to-end incident on the built-in simulator, or `scripts/work/demo-pg.sh` for the same on `harness all` + PostgreSQL with change/alert correlation, idempotent replay, `kill -9` crash recovery and pod topology checks.

- **Queues and resource pools**: five scheduling queues (`critical-mitigation`, `incident-investigate`, `routine-work`, `batch-evaluation`, `background-improvement`), each with its own claim loop and concurrency, plus pools for model runs (per tenant, across replicas), production actions and world snapshots. A full pool defers a step instead of failing it; queues never relax approval or risk rules.
- **Bounds**: besides runs, replans, duration, agents and actions, a template caps the total model spend of a Work (`max_cost_usd`), its active watches (`max_watches`, default 8), its evidence (`max_evidence` 500 / `max_evidence_bytes` 4 MiB) and the correlated events per minute that reach it (`max_event_rate`, default 120: past it, events stay linked in the inbox but neither grow the timeline nor wake the Work). A step refused by a bound blocks the Work with the reason; hits are counted in `harness_work_limit_total{limit}`. Per-run tokens, cost and parallel read-only tools are bounded by the run profile; snapshot depth and size by the world service.
- **Evidence planning**: before a run or agents stage starts and the Work already has competing hypotheses, the framework ranks read-only checks by how well they separate them (discrimination × output trust × freshness, minus latency, cost and load) and puts the top checks in each run's goal; parallel agents get different checks. Only tools the run's profile shows, that are R0 after risk overrides, that the policy allows without approval and that fit the remaining budget can be planned; a run's `next_checks` suggestions only re-rank those. Plans are on the timeline (`work.evidence_planned`) and counted in `harness_evidence_plan_total`. Operators describe checks with tool labels `evidence.topics`, `evidence.latency`, `evidence.cost`, `evidence.load` and `evidence.exclude`; stages tune it with `evidence_plan: {max_checks, disabled}`; `HARNESS_EVIDENCE_PLANNING=false` turns it off.
- **Security**: roles `viewer`, `operator`, `approver`, `admin`, `service` (events only) and `break_glass` (never implied); per-principal scopes limit event sources/types, resources and the approvable risk. R3 is never allowed, R2 always needs an approval bound to the intent hash; denials, approvals and break-glass are audited.
- **Who sees what (team server)**: roles say what a caller may *do*; a second rule says whose data they may *see*. A user's chats and the runs behind them are theirs: other members of the tenant, operators included, get `404` (the same as a missing id) for their sessions, runs, events, streams, attachments and reasoning records, and the session and run lists contain only their own. Runs no user started (triggers, schedules, Works and their stages, system fan-out) are shared operational work and are stored with initiator `system`; a run of unrecognized origin is admin-only. Admins see everything. An approver can open a run that has an approval request and read the session of a pending approval, and sees every pending approval in the inbox, so they can judge what they approve; on that run they may issue only approval decisions (`approve_tool`, `reject_tool`, `resolve_unknown`, `override_result`) — cancel, pause, retry, fork, feedback and the rest stay with its owner (`403 approver_scope`). Other users see only the approvals on their own runs. In the provenance graph, run, step and thought nodes carry who started their run and are shown only for shared runs and the caller's own; a node with no recognizable owner is hidden, as are other users' personal-memory titles and their shard. Works and the world/event APIs are shared by design (role-gated, tenant-wide) and have no route that links an existing private chat run into a Work. Create-idempotency keys are private to the caller. The local single-user runtime is unaffected (its token is an admin).
- **Domain plugins**: `sre` (Prometheus/Alertmanager, Kubernetes, OTel, GitOps/Argo CD, Istio traffic, CMDB, Jira, AI infra) and `sre-sim`; source-native webhooks at `POST /api/sources/{source}/events`; external plugins use `pkg/sdk`.
- **Evaluation and learning**: per-Work scorecard and safety gates (`/evaluation`), ledger-based postmortems (`/postmortem`, Markdown or a review Work), `postmortem` and `follow-up` templates, playbook proposals (`/playbook`) and memories with applicability and verified-outcome promotion.
- **Work bench**: `harness work-bench run bench/cases` replays incidents deterministically with expectations and a baseline gate; `record`/`replay` turn a real Work into a case.
- **Observability**: Work, action, event, watch and world metrics, with a Grafana dashboard and alert rules in `deploy/observability/`.
- **Desktop**: a Works view with outcomes, scorecard, action approvals, hypotheses, timeline and postmortems.

## Tests

```bash
HARNESS_PG_TEST_URL=postgres://localhost/harness_test go test -race ./...
harness work-bench run bench/cases
```

The CI gates are organized around correctness, compatibility, fault recovery and performance budgets:

- **gofmt, go vet** (also with `-tags=integration`).
- **Unit tests** on SQLite and PostgreSQL, plain and with `-race`.
- **Migrations are append-only**: `migrations/checksums.sha256` pins every applied file. After adding a migration, record it with `go test ./migrations -run AppendOnly -update-checksums`; editing a recorded migration fails the build.
- **Upgrade compatibility**: `TestUpgradeKeepsOldRecordsReadable` checks Run, Memory and Work records after offline adoption. The migration suite covers 0051 and 0052, drift, concurrent startup and failed incremental migrations.
- **Fault injection** (`go test -tags=integration ./internal/orchestration -run Fault`): three replicas process the same Works while replicas crash mid-pass, commits are lost after they succeeded and the executor times out before or after applying. The gate: every effect is dispatched and applied at most once, nothing needing approval is dispatched without it, every SUCCEEDED Work has a SATISFIED outcome, and the only other end state is BLOCKED on an unknown effect for a human. The run logs its seed; set `HARNESS_CHAOS_SEED` to replay one.
- **Bench and load**: the benchmark cases, then `harness work-bench load`, which reports p50/p95/p99 and throughput for Work creation, event correlation, wake lag (a Work becoming due until an orchestrator starts it) and world snapshots, and fails when a series breaks the `-budget` file:

```bash
harness work-bench load -budget bench/load-budget.json            # temporary SQLite store
HARNESS_DATABASE_URL=postgres://localhost/scratch harness work-bench load -store postgres -works 2000 -events 20000
```

CI runs the SQLite workload twice. The latency gate uses a temporary database and WAL on Linux tmpfs (`TMPDIR=/dev/shm`) to isolate the control plane from runner disk latency. The `bench-results` artifact contains `load-sqlite.json` for that run and `load-sqlite-disk.json` for the same workload on the runner's temporary disk. Operation errors fail both runs. Disk latency is diagnostic. To check a deployment volume, set `TMPDIR` to a directory on that volume and run the command above with `-budget`.

Point `-store postgres` at a migrated scratch database: the run writes Works, events and facts under tenant `load`.

PostgreSQL tests (including the control-plane contract tests, which always run on SQLite too) read `HARNESS_PG_TEST_URL` and are skipped when it is unset; use a UTF-8 database, since full-text search on `SQL_ASCII` drops CJK text. The live planner probe exercises the real provider tool-call path (and exits non-zero if the model does not call `submit_flow` with a valid plan):

```bash
ANTHROPIC_API_KEY=sk-ant-... go run ./cmd/plancheck -goal "restart checkout after approval"
```

### Release packaging

Pushing a `v*` tag publishes the command-line binary for linux/darwin/windows and the desktop app (macOS `.dmg`/`.zip`, Linux `.tar.gz`, Windows `.zip`) with `SHA256SUMS.txt`. The macOS app is ad-hoc signed, not notarized, and the Windows build is unsigned, so the OS asks for confirmation on first launch. Build locally with `desktop/build.sh && desktop/package.sh` (`DESKTOP_VERSION=v1.2.3` sets the version).

### Inference ingress acceptance

Configure ingress counters at the user-facing boundary. Shadow mode keeps the legacy objective authoritative during calibration. Enforce mode requires sufficient effective traffic, fresh unambiguous counters and a consistent satisfaction ratio for the service and each configured stratum. Strata can overlap. An individual subset cannot contain more satisfied or unsatisfied requests than the service. A future timestamp, partial data, invalid ratio or conflicting counters prevents a positive decision. Keep the active objective unchanged for in-flight incidents and switch modes for new incidents after checking shadow results.

### Cross-layer inference diagnostics

An inference service can bind up to eight unique gauges or recording rules via `diagnostic_signals`, for example `[{"layer":"nccl","metric":"service_collective_wait_seconds","max":0.04}]`. Allowed layers are `gpu`, `nccl`, `network` and `storage`. Map each signal to that service’s selector, specify a nonnegative maximum in the rule’s units and validate its freshness independently. The diagnosis reports supporting, contradicting and unknown readings plus follow-up checks. An unhealthy or unknown configured signal blocks ordinary pool expansion, including dispatch after approval. Correlation alone does not establish causality. For optional Kubernetes service discovery see [topology](topology.zh-CN.md).

Run `harness work-bench blind-http -rounds 3 -seed 71` and repeat with `-business` to compare status-only acceptance against a content and shard check on identical loopback fault cases. Use `-model` only with an explicitly configured benchmark gateway. The [blind trial guide](blind-http.zh-CN.md) documents independent scoring, Wilson intervals and simulated action boundaries.
