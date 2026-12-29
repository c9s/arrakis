{{- define "arrakis.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "arrakis.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains (include "arrakis.name" .) .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "arrakis.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Labels; call with (dict "root" $ "component" "marketdata"). */}}
{{- define "arrakis.selectorLabels" -}}
app.kubernetes.io/name: {{ include "arrakis.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "arrakis.labels" -}}
{{ include "arrakis.selectorLabels" . }}
app.kubernetes.io/version: {{ .root.Values.image.tag | default .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version }}
{{- end -}}

{{/* A component's object name: <fullname>-<component>. */}}
{{- define "arrakis.component" -}}
{{- printf "%s-%s" (include "arrakis.fullname" .root) .component | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "arrakis.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}

{{/* In-cluster gRPC URL of a service; call with (dict "root" $ "component" "marketdata" "port" 50051). */}}
{{- define "arrakis.grpcUrl" -}}
http://{{ include "arrakis.component" . }}:{{ .port }}
{{- end -}}

{{/* The market data gateway's TOML: this release's shards by name, then other servers. */}}
{{- define "arrakis.gatewayConfig" -}}
{{- $root := . -}}
{{- range $name := keys .Values.marketdata.shards | sortAlpha }}
[[upstreams]]
name = {{ $name | quote }}
url = {{ include "arrakis.grpcUrl" (dict "root" $root "component" (printf "marketdata-%s" $name) "port" $root.Values.marketdata.port) | quote }}
{{ end }}
{{- range .Values.marketdata.upstreams }}
[[upstreams]]
name = {{ .name | quote }}
url = {{ .url | quote }}
{{ end }}
{{- end -}}

{{/* A service's TOML: its `config` value, else the chart's file. */}}
{{- define "arrakis.config" -}}
{{- if .value -}}{{ .value }}{{- else -}}{{ .root.Files.Get (printf "files/%s" .file) }}{{- end -}}
{{- end -}}

{{/* Pod fields every component shares. */}}
{{- define "arrakis.podCommon" -}}
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
securityContext:
  {{- toYaml .Values.podSecurityContext | nindent 2 }}
{{- with .Values.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.affinity }}
affinity:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* The browser URL of a service's /ws: the value, else wss://<host>/ws of the enabled tunnel or ingress. */}}
{{- define "arrakis.browserUrl" -}}
{{- $url := index .root.Values.web.urls .component -}}
{{- $tunnel := index .root.Values.cloudflared.hosts .component -}}
{{- $host := index .root.Values.ingress.hosts .component -}}
{{- if $url -}}{{ $url }}
{{- else if and .root.Values.cloudflared.enabled $tunnel -}}wss://{{ $tunnel }}/ws
{{- else if and .root.Values.ingress.enabled $host -}}wss://{{ $host }}/ws
{{- end -}}
{{- end -}}
