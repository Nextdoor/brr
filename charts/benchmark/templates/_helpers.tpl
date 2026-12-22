{{/*
Chart name.
*/}}
{{- define "benchmark.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Fully qualified app name.
*/}}
{{- define "benchmark.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "benchmark.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "benchmark.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | default .Chart.Version | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "benchmark.selectorLabels" -}}
app.kubernetes.io/name: {{ include "benchmark.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
AZ affinity — schedule in the same availability zone as the benchmark pod.
The benchmark pod is the AZ anchor: it schedules first with no affinity,
then all other components co-locate to its zone.
*/}}
{{- define "benchmark.azAffinity" -}}
{{- if .Values.azAffinity.enabled }}
podAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - labelSelector:
        matchLabels:
          benchmark-role: bench
      topologyKey: {{ .Values.azAffinity.topologyKey }}
{{- end }}
{{- end }}

{{/*
AZ affinity + anti-affinity to BRR node.
Used by Valkey to land in same AZ as the benchmark pod but on a different
node than BRR.
*/}}
{{- define "benchmark.azAffinityAntiNode" -}}
{{- if .Values.azAffinity.enabled }}
podAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - labelSelector:
        matchLabels:
          benchmark-role: bench
      topologyKey: {{ .Values.azAffinity.topologyKey }}
podAntiAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    - labelSelector:
        matchLabels:
          app.kubernetes.io/name: brr
          app.kubernetes.io/instance: {{ .Release.Name }}
      topologyKey: kubernetes.io/hostname
{{- end }}
{{- end }}

{{/*
AZ affinity + anti-affinity to the BRR and Valkey nodes.
Used by Kvrocks to land in the same AZ as the benchmark pod but on a node of
its own. Kubernetes enforces required anti-affinity both ways, so BRR and
Valkey also stay off a node Kvrocks already runs on.
*/}}
{{- define "benchmark.kvrocksAffinity" -}}
{{- if .Values.azAffinity.enabled }}
{{- include "benchmark.azAffinityAntiNode" . }}
    - labelSelector:
        matchLabels:
          {{- include "benchmark.selectorLabels" . | nindent 10 }}
          app.kubernetes.io/component: valkey
      topologyKey: kubernetes.io/hostname
{{- end }}
{{- end }}
