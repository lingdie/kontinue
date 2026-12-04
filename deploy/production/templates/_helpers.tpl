{{/* Workload selectors also identify the corresponding Service and PDB. */}}
{{- define "kontinue.labels" -}}
app: {{ .name }}
app.kubernetes.io/instance: {{ .release }}
{{- end }}

{{- define "kontinue.redisEnv" -}}
- name: REDIS_URL
  value: {{ .Values.redis.url | quote }}
- name: REDIS_USERNAME
  valueFrom:
    secretKeyRef: {name: {{ .Values.secrets.redis | quote }}, key: username}
- name: REDIS_PASSWORD
  valueFrom:
    secretKeyRef: {name: {{ .Values.secrets.redis | quote }}, key: password}
- name: REDIS_CA_FILE
  value: /etc/kontinue/trust/redis.crt
{{- if .Values.redis.clientTLSSecret }}
- name: REDIS_CLIENT_CERT_FILE
  value: /etc/kontinue/redis-client/tls.crt
- name: REDIS_CLIENT_KEY_FILE
  value: /etc/kontinue/redis-client/tls.key
{{- end }}
- name: KONTINUE_TRACE_TOKENS_FILE
  value: /etc/kontinue/traces/tokens.json
{{- end }}

{{- define "kontinue.commonMounts" -}}
- {name: trust, mountPath: /etc/kontinue/trust, readOnly: true}
- {name: traces, mountPath: /etc/kontinue/traces, readOnly: true}
{{- if .Values.redis.clientTLSSecret }}
- {name: redis-client, mountPath: /etc/kontinue/redis-client, readOnly: true}
{{- end }}
{{- end }}

{{- define "kontinue.commonVolumes" -}}
- name: trust
  configMap: {name: {{ .Values.trustConfigMap | quote }}}
- name: traces
  secret: {secretName: {{ .Values.secrets.traces | quote }}}
{{- if .Values.redis.clientTLSSecret }}
- name: redis-client
  secret: {secretName: {{ .Values.redis.clientTLSSecret | quote }}}
{{- end }}
{{- end }}

{{- define "kontinue.storageEnv" -}}
- name: CAS_HTTP_URL
  value: {{ .Values.s3.url | quote }}
- name: CAS_S3_REGION
  value: {{ .Values.s3.region | quote }}
- name: CAS_CA_FILE
  value: /etc/kontinue/trust/s3.crt
{{- if .Values.s3.credentialsSecret }}
- name: CAS_S3_CREDENTIALS_FILE
  value: /etc/kontinue/s3/credentials.json
{{- end }}
- name: NODE_RPC_CA_FILE
  value: /etc/kontinue/trust/node-rpc.crt
- name: NODE_RPC_CERT_FILE
  value: /etc/kontinue/rpc/tls.crt
- name: NODE_RPC_KEY_FILE
  value: /etc/kontinue/rpc/tls.key
{{- end }}

{{- define "kontinue.storageMounts" -}}
- {name: rpc-identity, mountPath: /etc/kontinue/rpc, readOnly: true}
{{- if .Values.s3.credentialsSecret }}
- {name: s3-identity, mountPath: /etc/kontinue/s3, readOnly: true}
{{- end }}
{{- end }}

{{- define "kontinue.s3Volume" -}}
{{- if .Values.s3.credentialsSecret -}}
- name: s3-identity
  secret: {secretName: {{ .Values.s3.credentialsSecret | quote }}}
{{- end }}
{{- end }}
