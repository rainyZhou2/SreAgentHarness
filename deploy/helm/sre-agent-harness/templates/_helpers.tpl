{{- define "harness.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}
{{- end }}

{{- define "harness.validate" -}}
{{- $budget := .Values.databaseBudget -}}
{{- if and $budget.criticalReserved (or (not $budget.maxConnections) (ge (int $budget.criticalReserved) (int $budget.scheduler))) -}}
{{- fail "criticalReserved requires an explicit database budget and at least one ordinary scheduler connection" -}}
{{- end -}}
{{- $required := int64 $budget.reserved -}}
{{- range $role, $count := .Values.replicas -}}
{{- if and $.Values.zoneSpread (lt (int $count) 3) -}}
{{- fail (printf "zoneSpread requires at least three replicas for %s" $role) -}}
{{- end -}}
{{- /* Each role can surge by one pod. Each process also owns a LISTEN session. */ -}}
{{- $required = add $required (mul (add1 $count) (add1 (index $budget $role))) -}}
{{- end -}}
{{- if and (gt (int64 $budget.maxConnections) 0) (gt $required (int64 $budget.maxConnections)) -}}
{{- fail (printf "databaseBudget requires at least %d connections including reserve and rollout" $required) -}}
{{- end -}}
{{- if eq .Values.migrationSecret .Values.runtimeSecret -}}
{{- fail "use a separate migration identity" -}}
{{- end -}}
{{- if or (eq .Values.runtimeEnvSecret .Values.migrationSecret) (eq .Values.runtimeEnvSecret .Values.runtimeSecret) -}}
{{- fail "runtimeEnvSecret must be separate from runtimeSecret and migrationSecret" -}}
{{- end -}}
{{- if and .Values.runtimeFileKeys (has .Values.runtimeConfigKey .Values.runtimeFileKeys) -}}
{{- fail "runtimeFileKeys must not include runtimeConfigKey" -}}
{{- end -}}
{{- if and .Values.serviceAccountToken (or (not .Values.serviceAccountName) (eq .Values.serviceAccountName "default")) -}}
{{- fail "serviceAccountToken requires a dedicated serviceAccountName" -}}
{{- end -}}
{{- if and .Values.actions.enabled (not (and .Values.runtimeConfigKey .Values.actions.allowlist .Values.actions.scope)) -}}
{{- fail "actions.enabled requires runtimeConfigKey, actions.allowlist and actions.scope" -}}
{{- end -}}
{{- if eq .Values.artifactBackend "s3" -}}
{{- if or .Values.artifactClaim (not .Values.runtimeConfigKey) -}}
{{- fail "artifactBackend=s3 requires runtimeConfigKey and an empty artifactClaim" -}}
{{- end -}}
{{- else if not .Values.artifactClaim -}}
{{- fail "artifactBackend=fs requires artifactClaim" -}}
{{- end -}}
{{- end }}

{{- define "harness.pod" -}}
securityContext:
  runAsNonRoot: true
  runAsUser: 65532
  runAsGroup: 65532
  fsGroup: 65532
  seccompProfile: {type: RuntimeDefault}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}

{{- define "harness.container" -}}
image: {{ include "harness.image" . | quote }}
imagePullPolicy: {{ .Values.image.pullPolicy }}
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities: {drop: ["ALL"]}
resources:
  {{- toYaml .Values.resources | nindent 2 }}
{{- end }}
