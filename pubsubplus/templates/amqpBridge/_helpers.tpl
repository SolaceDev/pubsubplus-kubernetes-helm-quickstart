{{/*
Helpers for the opt-in AMQP bridge. All take the root context.
*/}}

{{- define "amqpBridge.name" -}}
{{- /*
The base is capped at 38, so <name> is at most 50 characters: the Jobs' -create-r<rev> (9 + rev) fits
63 for revisions up to 9999 (the job-name pod label), and the StatefulSet stays within 52 (its
controller-revision-hash label adds an 11-character suffix).
*/ -}}
{{- printf "%s-amqp-bridge" (include "solace.fullname" . | trunc 38 | trimSuffix "-") -}}
{{- end -}}

{{- define "amqpBridge.selectorLabels" -}}
app.kubernetes.io/name: amqp-bridge
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: amqp091-bridge
{{- end -}}

{{- define "amqpBridge.labels" -}}
{{ include "amqpBridge.selectorLabels" . }}
{{- end -}}

{{/* repository@digest if digest is set, else repository:tag. */}}
{{- define "amqpBridge.image" -}}
{{- $img := .Values.amqpBridge.image -}}
{{- if not $img.repository -}}
{{- fail "amqpBridge.image.repository is required when amqpBridge.enabled=true" -}}
{{- end -}}
{{- if $img.digest -}}
{{- printf "%s@%s" $img.repository $img.digest -}}
{{- else if $img.tag -}}
{{- printf "%s:%s" $img.repository (toString $img.tag) -}}
{{- else -}}
{{- fail "amqpBridge.image.tag or amqpBridge.image.digest is required when amqpBridge.enabled=true" -}}
{{- end -}}
{{- end -}}

{{/* Number of broker pods. */}}
{{- define "amqpBridge.brokerPods" -}}
{{- if .Values.solace.redundancy -}}3{{- else -}}1{{- end -}}
{{- end -}}

{{/* Maximum bridge instances: sizes SAB_MAX_INSTANCES and the client profile. */}}
{{- define "amqpBridge.instances" -}}
{{- if eq .Values.amqpBridge.deployment "sidecar" -}}
{{- include "amqpBridge.brokerPods" . -}}
{{- else -}}
{{- .Values.amqpBridge.companion.maxReplicas -}}
{{- end -}}
{{- end -}}

{{/* "true" when the broker's TLS listeners are used: the chart's tls.enabled and amqpBridge.tls.broker both set. */}}
{{- define "amqpBridge.brokerTls" -}}
{{- if and .Values.tls .Values.tls.enabled .Values.amqpBridge.tls.broker -}}true{{- end -}}
{{- end -}}

{{- define "amqpBridge.smfHosts" -}}
{{- if include "amqpBridge.brokerTls" . -}}
{{- printf "tcps://%s.%s.svc:55443" (include "solace.fullname" .) .Release.Namespace -}}
{{- else -}}
{{- printf "tcp://%s.%s.svc:55555" (include "solace.fullname" .) .Release.Namespace -}}
{{- end -}}
{{- end -}}

{{- define "amqpBridge.sempUrls" -}}
{{- if include "amqpBridge.brokerTls" . -}}
{{- printf "https://%s.%s.svc:1943" (include "solace.fullname" .) .Release.Namespace -}}
{{- else -}}
{{- printf "http://%s.%s.svc:8080" (include "solace.fullname" .) .Release.Namespace -}}
{{- end -}}
{{- end -}}

{{/*
SAB_TOTAL_MEMORY and GOMEMLIMIT env entries, in bytes: the memory limit less
a fifth of it, taking off at most 2 GiB (the bridge chart's own formula).
Emits list items; include with nindent.
*/}}
{{- define "amqpBridge.memoryEnv" -}}
{{- $limit := mul (int64 .Values.amqpBridge.resources.memoryMi) 1048576 -}}
{{- $off := min (div $limit 5) 2147483648 -}}
{{- $total := sub $limit $off -}}
- name: SAB_TOTAL_MEMORY
  value: {{ $total | quote }}
- name: GOMEMLIMIT
  value: {{ $total | quote }}
{{- end -}}

{{- define "amqpBridge.validate" -}}
{{- $b := .Values.amqpBridge -}}
{{- if not (has $b.deployment (list "companion" "sidecar")) -}}
{{- fail (printf "amqpBridge.deployment must be companion or sidecar, got %q" (toString $b.deployment)) -}}
{{- end -}}
{{- if lt (int $b.companion.maxReplicas) (int $b.companion.replicas) -}}
{{- fail (printf "amqpBridge.companion.maxReplicas (%v) must be >= amqpBridge.companion.replicas (%v)" $b.companion.maxReplicas $b.companion.replicas) -}}
{{- end -}}
{{- if not (hasSuffix "/" (toString $b.service)) -}}
{{- fail (printf "amqpBridge.service must end in \"/\", got %q" (toString $b.service)) -}}
{{- end -}}
{{- $_ := include "amqpBridge.image" . -}}
{{- end -}}
