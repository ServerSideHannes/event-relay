{{- define "event-relay.selectorLabels" -}}
app.kubernetes.io/name: event-relay
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end }}

{{- define "event-relay.labels" -}}
{{ include "event-relay.selectorLabels" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | replace "+" "_" }}
{{- end }}

{{- define "event-relay.workerPort" -}}
{{ get (dict "clickhouse" 3051 "clickhouse-json" 3052 "mixpanel" 3053) . }}
{{- end }}
