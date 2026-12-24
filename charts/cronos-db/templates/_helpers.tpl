{{/*
Expand the name of the chart.
*/}}
{{- define "cronos-db.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "cronos-db.fullname" -}}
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
Create chart name and version as used by the chart label.
*/}}
{{- define "cronos-db.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "cronos-db.labels" -}}
helm.sh/chart: {{ include "cronos-db.chart" . }}
{{ include "cronos-db.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "cronos-db.selectorLabels" -}}
app.kubernetes.io/name: {{ include "cronos-db.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "cronos-db.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "cronos-db.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Headless service name used for stable pod DNS.
*/}}
{{- define "cronos-db.headlessServiceName" -}}
{{- printf "%s-headless" (include "cronos-db.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Cluster seeds based on StatefulSet pod names and headless service.
*/}}
{{- define "cronos-db.clusterSeeds" -}}
{{- $fullname := include "cronos-db.fullname" . }}
{{- $headless := include "cronos-db.headlessServiceName" . }}
{{- $namespace := .Release.Namespace }}
{{- $count := int .Values.replicaCount }}
{{- $port := int .Values.headlessService.gossipPort }}
{{- $seeds := list }}
{{- range $i := until $count }}
{{- $seeds = append $seeds (printf "%s-%d.%s.%s.svc:%d" $fullname $i $headless $namespace $port) }}
{{- end }}
{{- join "," $seeds }}
{{- end }}

{{/*
How the HTTP port is spoken to: HTTPS when the pods serve it over TLS.
*/}}
{{- define "cronos-db.httpScheme" -}}
{{- if and .Values.tls.enabled .Values.tls.http -}}HTTPS{{- else -}}HTTP{{- end -}}
{{- end }}

{{/*
Hash of the settings in the ConfigMap. Pods read them when they start, so a
change has to restart them. The seeds and the expected nodes follow the replica
count and matter only to a node that joins or forms a cluster: scaling does not
restart the running pods.
*/}}
{{- define "cronos-db.configChecksum" -}}
{{- $config := include (print $.Template.BasePath "/configmap.yaml") . | fromYaml }}
{{- omit $config.data "CRONOS_CLUSTER_SEEDS" "CRONOS_CLUSTER_EXPECTED_NODES" | toJson | sha256sum }}
{{- end }}

{{/*
Regular expression for the "job" label of the scraped pods. A ServiceMonitor
sets it to the name of the Service, which nameOverride and fullnameOverride
change; other scrape configurations commonly say "cronos-db".
*/}}
{{- define "cronos-db.jobRegex" -}}
{{- $fullname := include "cronos-db.fullname" . }}
{{- if contains "cronos-db" $fullname -}}
.*cronos-db.*
{{- else -}}
.*(cronos-db|{{ $fullname }}).*
{{- end }}
{{- end }}
