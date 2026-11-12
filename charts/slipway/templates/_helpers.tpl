{{/*
Chart name, used as the app.kubernetes.io/name label.
*/}}
{{- define "slipway.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Prefix of every resource name. A release named after the chart is not repeated.
*/}}
{{- define "slipway.fullname" -}}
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
{{- define "slipway.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "slipway.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Labels selecting the controller manager Pods.
*/}}
{{- define "slipway.controller.selectorLabels" -}}
app.kubernetes.io/name: {{ include "slipway.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: controller
{{- end }}

{{/*
The worker Deployment and callback Service share a name. Leave room for the
suffix within the Service's 63-character name limit.
*/}}
{{- define "slipway.worker.name" -}}
{{- printf "%s-worker" (include "slipway.fullname" . | trunc 56 | trimSuffix "-") }}
{{- end }}

{{/*
Labels selecting the worker Pods.
*/}}
{{- define "slipway.worker.selectorLabels" -}}
app.kubernetes.io/name: {{ include "slipway.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: worker
{{- end }}

{{/*
Name of the ServiceAccount the workloads run as.
*/}}
{{- define "slipway.serviceAccountName" -}}
{{- default (include "slipway.fullname" .) .Values.serviceAccount.name }}
{{- end }}

{{/*
The controller and worker present the same identity to kagent because kagent
accepts work for a Session from the identity that created it.
*/}}
{{- define "slipway.kagent.args" -}}
- --kagent-api-url={{ required "kagent.apiURL is required" .Values.kagent.apiURL }}
{{- if .Values.kagent.auth.serviceAccountToken }}
- --kagent-token-file=/var/run/secrets/slipway.dev/kagent/token
{{- end }}
{{- with .Values.kagent.auth.userID }}
- --kagent-user-id={{ . }}
{{- end }}
{{- end }}

{{- define "slipway.kagent.tokenMount" -}}
- name: kagent-token
  mountPath: /var/run/secrets/slipway.dev/kagent
  readOnly: true
{{- end }}

{{- define "slipway.kagent.tokenVolume" -}}
# The kubelet rotates this token, and Slipway reads the file on every call to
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
{{- define "slipway.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}
