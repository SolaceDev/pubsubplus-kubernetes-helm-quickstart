{{/*
The bridge as an extra container in the broker's StatefulSet pods.
Include with nindent 6. The pod's own securityContext is not touched;
the pod fsGroup is a supplementary group of every container, so the
0440 Secret files are readable by the bridge's user.
*/}}
{{- define "amqpBridge.sidecarContainer" -}}
{{- $b := .Values.amqpBridge -}}
{{- $nodeName := printf "rabbit@$(POD_NAME).%s-discovery.$(POD_NAMESPACE)" (include "solace.fullname" .) -}}
- name: amqp-bridge
  image: {{ include "amqpBridge.image" . | quote }}
  {{- with $b.image.pullPolicy }}
  imagePullPolicy: {{ . }}
  {{- end }}
  args: [serve]
  securityContext:
    {{- include "amqpBridge.containerSecurityContext" . | nindent 4 }}
  env:
  {{- include "amqpBridge.env" (dict "root" . "nodeName" $nodeName "amqpPort" $b.sidecar.amqpPort "mgmtPort" $b.sidecar.managementPort) | nindent 2 }}
  ports:
  - name: private
    containerPort: 15690
  - name: amqp
    containerPort: {{ $b.sidecar.amqpPort | int }}
  - name: management
    containerPort: {{ $b.sidecar.managementPort | int }}
  # Liveness only: a bridge that is running but not ready must not take the broker pod out of service.
  # (A bridge container that is not running does: the pod is NotReady until it is back.)
  livenessProbe:
    {{- include "amqpBridge.livenessProbe" (dict "root" . "sidecar" true) | nindent 4 }}
  resources:
    {{- include "amqpBridge.resources" . | nindent 4 }}
  volumeMounts:
  {{- include "amqpBridge.secretVolumeMounts" . | nindent 2 }}
{{- end -}}

{{/*
Sidecar mode turns off the pod's ServiceAccount token automount, so the network-facing bridge never gets
the broker's token (its ServiceAccount may patch pods). The broker container alone mounts the token, in
the standard in-cluster layout, so its pod-label patching keeps working.
*/}}
{{- define "amqpBridge.brokerTokenVolumeMount" -}}
- name: amqp-bridge-broker-sa-token
  mountPath: /var/run/secrets/kubernetes.io/serviceaccount
  readOnly: true
{{- end -}}

{{- define "amqpBridge.brokerTokenVolume" -}}
- name: amqp-bridge-broker-sa-token
  projected:
    defaultMode: 420
    sources:
    - serviceAccountToken:
        path: token
        expirationSeconds: 3607
    - configMap:
        name: kube-root-ca.crt
        items:
        - key: ca.crt
          path: ca.crt
    - downwardAPI:
        items:
        - path: namespace
          fieldRef:
            apiVersion: v1
            fieldPath: metadata.namespace
{{- end -}}
