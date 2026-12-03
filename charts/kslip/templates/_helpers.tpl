{{/*
Chart name, used as the app.kubernetes.io/name label.
*/}}
{{- define "kslip.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Prefix of every resource name. A release named after the chart is not repeated.
*/}}
{{- define "kslip.fullname" -}}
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
Labels on every resource.
*/}}
{{- define "kslip.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "kslip.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Labels selecting the controller manager Pods.
*/}}
{{- define "kslip.controller.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kslip.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: controller
{{- end }}

{{/*
Leave room for the callback suffix within the Service's name limit.
*/}}
{{- define "kslip.callback.name" -}}
{{- printf "%s-callback" (include "kslip.fullname" . | trunc 54 | trimSuffix "-") }}
{{- end }}

{{/*
Leave room for the metrics Service suffix within the 63-character DNS-1035 limit.
*/}}
{{- define "kslip.metrics.name" -}}
{{- printf "%s-controller-metrics" (include "kslip.fullname" . | trunc 44 | trimSuffix "-") }}
{{- end }}

{{/*
Name of the ServiceAccount the controller runs as.
*/}}
{{- define "kslip.serviceAccountName" -}}
{{- default (include "kslip.fullname" .) .Values.serviceAccount.name }}
{{- end }}

{{/*
The controller presents one identity because kagent accepts work for a
Session from the identity that created it.
*/}}
{{- define "kslip.kagent.args" -}}
- --kagent-api-url={{ required "kagent.apiURL is required" .Values.kagent.apiURL }}
{{- if .Values.kagent.auth.serviceAccountToken }}
- --kagent-token-file=/var/run/secrets/kslip.dev/kagent/token
{{- end }}
{{- with .Values.kagent.auth.userID }}
- --kagent-user-id={{ . }}
{{- end }}
{{- end }}

{{- define "kslip.kagent.tokenMount" -}}
- name: kagent-token
  mountPath: /var/run/secrets/kslip.dev/kagent
  readOnly: true
{{- end }}

{{- define "kslip.kagent.tokenVolume" -}}
# The kubelet rotates this token, and kslip reads the file on every call to
# kagent.
- name: kagent-token
  projected:
    sources:
      - serviceAccountToken:
          audience: kagent-invocation
          expirationSeconds: 3600
          path: token
{{- end }}

{{/*
Image reference.
*/}}
{{- define "kslip.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}
