{{/*
Pod-spec partials shared by the companion StatefulSet and the sidecar.
*/}}

{{/* Container securityContext (restricted). Include with nindent. */}}
{{- define "amqpBridge.containerSecurityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
capabilities:
  drop: [ALL]
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{/* Pod-level securityContext (restricted; fsGroup owns the Secrets' files). Include with nindent. */}}
{{- define "amqpBridge.podSecurityContext" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
fsGroup: 65532
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{/* "true" when the private listener has its TLS Secret. */}}
{{- define "amqpBridge.privateTls" -}}
{{- if .Values.amqpBridge.tls.private -}}true{{- end -}}
{{- end -}}

{{/*
Env list items for the bridge container; include with nindent.
Takes a dict: root, nodeName (SAB_NODE_NAME's value), amqpPort, mgmtPort.
*/}}
{{- define "amqpBridge.env" -}}
{{- $root := .root -}}
{{- $b := $root.Values.amqpBridge -}}
- name: POD_NAME
  valueFrom: {fieldRef: {fieldPath: metadata.name}}
- name: POD_NAMESPACE
  valueFrom: {fieldRef: {fieldPath: metadata.namespace}}
- name: POD_NODE_NAME
  valueFrom: {fieldRef: {fieldPath: spec.nodeName}}
- name: SAB_NODE_NAME
  value: {{ .nodeName | quote }}
- name: SAB_NODE_PORT
  value: {{ .amqpPort | int | toString | quote }}
- name: SAB_MANAGEMENT_PORT
  value: {{ .mgmtPort | int | toString | quote }}
- name: SAB_SERVICE
  value: {{ $b.service | quote }}
- name: SAB_SMF_HOSTS
  value: {{ include "amqpBridge.smfHosts" $root | quote }}
- name: SAB_SMF_VPN
  value: {{ $b.vpn | quote }}
- name: SAB_SEMP_URLS
  value: {{ include "amqpBridge.sempUrls" $root | quote }}
- name: SAB_QUEUE_OPEN_QUOTA_MB
  value: {{ $b.queueOpenQuotaMb | int64 | toString | quote }}
- name: SAB_MAX_INSTANCES
  value: {{ include "amqpBridge.instances" $root | int64 | toString | quote }}
{{ include "amqpBridge.memoryEnv" $root }}
- name: SAB_METRICS_OPEN
  value: {{ $b.metricsOpen | toString | quote }}
- name: OTEL_RESOURCE_ATTRIBUTES
  value: "k8s.pod.name=$(POD_NAME),k8s.namespace.name=$(POD_NAMESPACE),k8s.node.name=$(POD_NODE_NAME)"
{{- end -}}

{{/*
Name of the solace, semp or identities Secret: amqpBridge.existingSecrets.<kind>
when set, else <name>-<kind>. Takes a dict: root, kind.
*/}}
{{- define "amqpBridge.secretName" -}}
{{- $existing := default dict .root.Values.amqpBridge.existingSecrets -}}
{{- default (printf "%s-%s" (include "amqpBridge.name" .root) .kind) (get $existing .kind) -}}
{{- end -}}

{{/*
The Secrets the bridge mounts, as "<volume suffix>=<secret name>" lines:
solace, semp, identities always; private and broker only when set.
*/}}
{{- define "amqpBridge.secretList" -}}
solace={{ include "amqpBridge.secretName" (dict "root" . "kind" "solace") }}
semp={{ include "amqpBridge.secretName" (dict "root" . "kind" "semp") }}
identities={{ include "amqpBridge.secretName" (dict "root" . "kind" "identities") }}
{{- with .Values.amqpBridge.tls.private }}
private={{ . }}
{{- end }}
{{- if include "amqpBridge.brokerTls" . }}
broker={{ .Values.amqpBridge.tls.broker }}
{{- end }}
{{- end -}}

{{/* Pod volumes: whole Secrets, mode 0440. Include with nindent. */}}
{{- define "amqpBridge.secretVolumes" -}}
{{- range $line := splitList "\n" (include "amqpBridge.secretList" .) }}
{{- $kv := splitList "=" $line }}
- name: secret-{{ index $kv 0 }}
  secret:
    secretName: {{ index $kv 1 }}
    defaultMode: 288
{{- end }}
{{- with .Values.amqpBridge.tls.listeners }}
- name: tls-listeners
  secret:
    secretName: {{ . }}
    defaultMode: 288
{{- end }}
{{- end -}}

{{/* Container volumeMounts: whole Secrets, never subPath. Include with nindent. */}}
{{- define "amqpBridge.secretVolumeMounts" -}}
{{- range $line := splitList "\n" (include "amqpBridge.secretList" .) }}
{{- $kv := splitList "=" $line }}
- name: secret-{{ index $kv 0 }}
  mountPath: /etc/solace-amqp091-bridge/secrets/{{ index $kv 0 }}
  readOnly: true
{{- end }}
{{- if .Values.amqpBridge.tls.listeners }}
- name: tls-listeners
  mountPath: /etc/solace-amqp091-bridge/tls/listeners
  readOnly: true
{{- end }}
{{- end -}}

{{/* Container resources: memory request equals limit; cpu limit only when set. Include with nindent. */}}
{{- define "amqpBridge.resources" -}}
{{- $r := .Values.amqpBridge.resources -}}
requests:
  cpu: {{ $r.cpuRequest | quote }}
  memory: {{ printf "%dMi" ($r.memoryMi | int64) }}
limits:
  memory: {{ printf "%dMi" ($r.memoryMi | int64) }}
  {{- with $r.cpuLimit }}
  cpu: {{ . | quote }}
  {{- end }}
{{- end -}}

{{/*
Liveness probe on the private listener. Include with nindent. Takes a dict: root, sidecar (bool).
The companion has a startup probe in front of it. The sidecar has none, and every sidecar restart
takes the broker pod out of its Service, so it gets an initial delay and a slower period instead.
Three failures in a row restart the bridge in either mode.
*/}}
{{- define "amqpBridge.livenessProbe" -}}
{{- $scheme := ternary "HTTPS" "HTTP" (not (empty (include "amqpBridge.privateTls" .root))) -}}
httpGet: {path: /probe/live, port: private, scheme: {{ $scheme }}}
{{- if .sidecar }}
initialDelaySeconds: 60
periodSeconds: 20
{{- else }}
periodSeconds: 10
{{- end }}
timeoutSeconds: 60
failureThreshold: 3
{{- end -}}
