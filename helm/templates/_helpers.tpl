{{/* The admin port is on when admin.enabled is set. */}}
{{- define "policyd.adminOn" -}}
{{- if .Values.admin.enabled }}true{{ end }}
{{- end }}

{{/* The Secret with tls.crt, tls.key and ca.crt of the admin port. */}}
{{- define "policyd.adminTLSSecret" -}}
{{- .Values.admin.tls.secretName | default (printf "%s-policyd-admin-tls" .Release.Name) -}}
{{- end }}

{{/* The name yarctl pins as the server certificate name. */}}
{{- define "policyd.adminServerName" -}}
{{- required "admin.tls.serverName is required: the name yarctl pins (the internalTLS.serverName of yarilo)" .Values.admin.tls.serverName -}}
{{- end }}

{{/* The DNS names of the admin certificate: the pinned name, the role and
     the service. */}}
{{- define "policyd.adminTLSNames" -}}
- {{ include "policyd.adminServerName" . }}
- policyd.role.yarilo.internal
- {{ .Release.Name }}
- {{ printf "%s.%s.svc" .Release.Name .Release.Namespace }}
{{- end }}

{{/* The token Secret. */}}
{{- define "policyd.adminTokenSecret" -}}
{{- printf "%s-policyd-api-token" .Release.Name -}}
{{- end }}
