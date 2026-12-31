{{- define "raftkv.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "raftkv.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "raftkv.headlessService" -}}
{{- printf "%s-headless" (include "raftkv.fullname" .) -}}
{{- end -}}

{{- define "raftkv.labels" -}}
app.kubernetes.io/name: {{ include "raftkv.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "raftkv.peers" -}}
{{- $full := include "raftkv.fullname" . -}}
{{- $svc := include "raftkv.headlessService" . -}}
{{- $ns := .Release.Namespace -}}
{{- $port := int .Values.ports.raft -}}
{{- $n := int .Values.replicaCount -}}
{{- range $i := until $n -}}
{{- if $i }},{{ end -}}
{{- printf "%s-%d=%s-%d.%s.%s.svc.cluster.local:%d" $full $i $full $i $svc $ns $port -}}
{{- end -}}
{{- end -}}

{{- define "raftkv.clientPeers" -}}
{{- $full := include "raftkv.fullname" . -}}
{{- $svc := include "raftkv.headlessService" . -}}
{{- $ns := .Release.Namespace -}}
{{- $port := int .Values.ports.client -}}
{{- $n := int .Values.replicaCount -}}
{{- range $i := until $n -}}
{{- if $i }},{{ end -}}
{{- printf "%s-%d=%s-%d.%s.%s.svc.cluster.local:%d" $full $i $full $i $svc $ns $port -}}
{{- end -}}
{{- end -}}
