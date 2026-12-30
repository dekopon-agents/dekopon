{{/*
Name helpers.
*/}}
{{- define "dekopon.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dekopon.fullname" -}}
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

{{- define "dekopon.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "dekopon.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "dekopon.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dekopon.labels" -}}
helm.sh/chart: {{ include "dekopon.chart" . }}
{{ include "dekopon.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: dekopon
{{- end -}}

{{- define "dekopon.selectorLabels" -}}
app.kubernetes.io/name: {{ include "dekopon.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/*
Image reference. A digest wins over a tag; an empty tag means "v" + appVersion, because the
container-image workflow publishes under the Git tag and the Git tag carries the v.
*/}}
{{- define "dekopon.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (default (printf "v%s" .Chart.AppVersion) .Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{- define "dekopon.podIdEnv" -}}
- name: DEKOPON_POD_ID
  value: {{ list (include "dekopon.image" .) .Values.podAnnotations | toJson | sha256sum | trunc 16 | quote }}
{{- end -}}

{{- define "dekopon.consoleImage" -}}
{{- with .Values.console.image -}}
{{- if .digest -}}
{{- printf "%s@%s" .repository .digest -}}
{{- else if .tag -}}
{{- printf "%s:%s" .repository .tag -}}
{{- else -}}
{{- include "dekopon.image" $ -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "dekopon.initImage" -}}
{{- if .Values.initImage.digest -}}
{{- printf "%s@%s" .Values.initImage.repository .Values.initImage.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.initImage.repository .Values.initImage.tag -}}
{{- end -}}
{{- end -}}

{{/*
Object names.
*/}}
{{- define "dekopon.configSecretName" -}}
{{- printf "%s-config" (include "dekopon.fullname" .) -}}
{{- end -}}

{{- define "dekopon.gatewayConfigSecretName" -}}
{{- printf "%s-gateway-config" (include "dekopon.fullname" .) -}}
{{- end -}}

{{- define "dekopon.catalogConfigMapName" -}}
{{- printf "%s-catalog" (include "dekopon.fullname" .) -}}
{{- end -}}

{{- define "dekopon.stateClaimName" -}}
{{- if .Values.state.existingClaim -}}
{{- .Values.state.existingClaim -}}
{{- else -}}
{{- printf "%s-state" (include "dekopon.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "dekopon.providerStorageClaimName" -}}
{{- if .Values.providerStorage.existingClaim -}}
{{- .Values.providerStorage.existingClaim -}}
{{- else -}}
{{- printf "%s-provider-storage" (include "dekopon.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/*
Whether each optional file has a source at all.
*/}}
{{- define "dekopon.hasPolicies" -}}
{{- if or .Values.broker.policies.inline .Values.broker.policies.existingSecret -}}true{{- end -}}
{{- end -}}

{{- define "dekopon.hasSecretMap" -}}
{{- if or .Values.broker.secretMap.inline .Values.broker.secretMap.existingSecret -}}true{{- end -}}
{{- end -}}

{{- define "dekopon.hasInlineConfig" -}}
{{- if or .Values.broker.config.inline .Values.broker.policies.inline .Values.broker.secretMap.inline -}}true{{- end -}}
{{- end -}}

{{- define "dekopon.chatgptSecretName" -}}
{{- printf "%s-chatgpt" (include "dekopon.fullname" .) -}}
{{- end -}}

{{/*
The ChatGPT credential directory, always a subdirectory of the persistent claim. Composed rather
than configured: an emptyDir here would turn seed-once into seed-per-reschedule.
*/}}
{{- define "dekopon.chatgptDir" -}}
{{- printf "%s/%s" .Values.paths.stateDir .Values.gateway.chatgpt.subdir -}}
{{- end -}}

{{- define "dekopon.chatgptEnabled" -}}
{{- if and .Values.gateway.enabled .Values.gateway.chatgpt.enabled -}}true{{- end -}}
{{- end -}}

{{- define "dekopon.journalEnabled" -}}
{{- if and .Values.gateway.enabled .Values.gateway.journal.enabled -}}true{{- end -}}
{{- end -}}

{{- define "dekopon.journalDir" -}}
{{- printf "%s/%s" .Values.paths.stateDir .Values.gateway.journal.subdir -}}
{{- end -}}

{{- define "dekopon.assetsEnabled" -}}
{{- if and .Values.gateway.enabled .Values.gateway.assets.enabled -}}true{{- end -}}
{{- end -}}

{{- define "dekopon.assetsDir" -}}
{{- printf "%s/%s" .Values.paths.stateDir .Values.gateway.assets.subdir -}}
{{- end -}}

{{- define "dekopon.wakesEnabled" -}}
{{- if and .Values.gateway.enabled .Values.gateway.wakes.enabled -}}true{{- end -}}
{{- end -}}

{{- define "dekopon.wakesDir" -}}
{{- printf "%s/%s" .Values.paths.stateDir .Values.gateway.wakes.subdir -}}
{{- end -}}

{{- define "dekopon.brokerChatgptSecretName" -}}
{{- printf "%s-broker-chatgpt" (include "dekopon.fullname" .) -}}
{{- end -}}

{{/*
The broker's own ChatGPT credential directory. Composed for the same reason the gateway's is, and a
separate directory on purpose: two holders of one credential file eventually present a retired
refresh token and revoke the family for both.
*/}}
{{- define "dekopon.brokerChatgptDir" -}}
{{- printf "%s/%s" .Values.paths.stateDir .Values.broker.chatgpt.subdir -}}
{{- end -}}

{{/*
Unlike the gateway's, this does not depend on gateway.enabled: the consumer is dekopon-brokerd,
which is always in the pod.
*/}}
{{- define "dekopon.brokerChatgptEnabled" -}}
{{- if .Values.broker.chatgpt.enabled -}}true{{- end -}}
{{- end -}}

{{/*
The managed provider set's directory as the INIT container sees it: a subdirectory of the claim,
composed from paths.stateDir for the same reason the ChatGPT directories are. The broker sees the
same subtree at broker.providerSet.mountPath, which is a separate value because the broker never
mounts the claim root.
*/}}
{{- define "dekopon.providerSetDir" -}}
{{- printf "%s/%s" .Values.paths.stateDir .Values.broker.providerSet.subdir -}}
{{- end -}}

{{- define "dekopon.providerSetEnabled" -}}
{{- if .Values.broker.providerSet.enabled -}}true{{- end -}}
{{- end -}}

{{/*
The seed-once files, as a YAML list of
{label, owner, file, source, dir, value, reseed, secret, key}. Kept
apart from managedFiles because the handling is the opposite: managedFiles are overwritten on every
start, these must survive every start after the first.

`source` is the path inside the projected volume and `file` the destination leaf, because two
credential families that both default to chatgpt-auth.json would otherwise collide on one projected
path. `owner` selects which container identity the seeded file and its directory belong to — the
gateway's 65533 or the broker's 65532 — because each daemon refuses a credential it does not own.
The init container loops over this list, so a second seed needs no second copy of the seed-once
logic.
*/}}
{{- define "dekopon.seedFiles" -}}
{{- if include "dekopon.chatgptEnabled" . }}
- label: gateway ChatGPT credential
  owner: gateway
  file: {{ .Values.gateway.chatgpt.fileName }}
  source: {{ .Values.gateway.chatgpt.fileName }}
  dir: {{ include "dekopon.chatgptDir" . }}
  value: gateway.chatgpt.reseed
  reseed: {{ .Values.gateway.chatgpt.reseed }}
  secret: {{ default (include "dekopon.chatgptSecretName" .) .Values.gateway.chatgpt.existingSecret }}
  key: {{ if .Values.gateway.chatgpt.existingSecret }}{{ .Values.gateway.chatgpt.existingSecretKey }}{{ else }}{{ .Values.gateway.chatgpt.fileName }}{{ end }}
{{- end }}
{{- if include "dekopon.brokerChatgptEnabled" . }}
- label: broker ChatGPT credential
  owner: broker
  file: {{ .Values.broker.chatgpt.fileName }}
  source: broker-{{ .Values.broker.chatgpt.fileName }}
  dir: {{ include "dekopon.brokerChatgptDir" . }}
  value: broker.chatgpt.reseed
  reseed: {{ .Values.broker.chatgpt.reseed }}
  secret: {{ default (include "dekopon.brokerChatgptSecretName" .) .Values.broker.chatgpt.existingSecret }}
  key: {{ if .Values.broker.chatgpt.existingSecret }}{{ .Values.broker.chatgpt.existingSecretKey }}{{ else }}{{ .Values.broker.chatgpt.fileName }}{{ end }}
{{- end }}
{{- end -}}

{{- define "dekopon.brokerProjectedFiles" -}}
{{- if not .Values.broker.configDirectory.configMap }}
- file: broker.yaml
  secret: {{ default (include "dekopon.configSecretName" .) .Values.broker.config.existingSecret }}
  key: {{ if .Values.broker.config.existingSecret }}{{ .Values.broker.config.existingSecretKey }}{{ else }}broker.yaml{{ end }}
{{- end }}
{{- if include "dekopon.hasPolicies" . }}
- file: policies.cedar
  secret: {{ default (include "dekopon.configSecretName" .) .Values.broker.policies.existingSecret }}
  key: {{ if .Values.broker.policies.existingSecret }}{{ .Values.broker.policies.existingSecretKey }}{{ else }}policies.cedar{{ end }}
{{- end }}
{{- if include "dekopon.hasSecretMap" . }}
- file: secret-map.yaml
  secret: {{ default (include "dekopon.configSecretName" .) .Values.broker.secretMap.existingSecret }}
  key: {{ if .Values.broker.secretMap.existingSecret }}{{ .Values.broker.secretMap.existingSecretKey }}{{ else }}secret-map.yaml{{ end }}
{{- end }}
{{- end -}}

{{- define "dekopon.unusedVolumeName" -}}
{{- $names := list -}}
{{- range .ctx.Values.broker.secretSourceVolumes -}}
{{- $names = append $names .name -}}
{{- end -}}
{{- range $index := until (int (add1 (len $names))) -}}
{{- $name := ternary $.base (printf "%s-%d" $.base $index) (eq $index 0) -}}
{{- if not (has $name $names) -}}
{{- $name -}}
{{- break -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "dekopon.bootstrapFiles" -}}
{{- range .Values.broker.secretBootstrapFiles }}
- file: {{ .file }}
  secret: {{ .existingSecret }}
  key: {{ .existingSecretKey }}
{{- end }}
{{- end -}}

{{- define "dekopon.privateFiles" -}}
{{- range .Values.broker.privateFiles }}
- file: {{ .file }}
  source: private-{{ .file }}
  secret: {{ .existingSecret }}
  key: {{ .existingSecretKey }}
{{- end }}
{{- end -}}

{{- define "dekopon.configCheckPeers" -}}
{{- if and .Values.configCheck.broker.configMap .Values.broker.configDirectory.configMap .Values.broker.configDirectory.peers -}}true{{- end -}}
{{- end -}}

{{- define "dekopon.brokerDirectoryVolume" -}}
projected:
  defaultMode: 292
  sources:
    - configMap:
        name: {{ .source | quote }}
{{- if .peers }}
    - configMap:
        name: {{ .name }}
        items:
          - key: peers.yaml
            {{- /* ConfigMap keys cannot contain @, so kubelet cannot overwrite an authored peer file. */}}
            path: peers@chart.yaml
{{- end }}
{{- end -}}

{{- define "dekopon.peersFragment" -}}
{{- $uid := .Values.podSecurityContext.runAsUser | int -}}
apiVersion: dekopon.dev/brokerd/v1alpha1
identities:
  - uid: {{ $uid }}
    principal: dekopon-probe
    actor:
      type: service
      principal: dekopon-probe
{{- if .Values.gateway.enabled }}
  - uid: 65533
    principal: dekopon-gatewayd
    actor:
      type: service
      principal: dekopon-gatewayd
    attestor: {}
{{- end }}
{{- if and .Values.console.enabled .Values.console.subject }}
  - uid: 65535
    principal: dekopon-console
    actor:
      type: service
      principal: dekopon-console
    attestor:
      namespaces: [{{ .Values.console.subject | toJson }}]
{{- end }}
{{- end -}}

{{/*
A configDirectory is opaque to the chart, so without an inline shutdown grace it requires an
explicit drainBudget assumption rather than silently using the daemon's 120000 ms default.
*/}}
{{- define "dekopon.brokerShutdownGraceMs" -}}
{{- $parsed := dict -}}
{{- if .Values.broker.config.inline -}}
{{- $parsed = .Values.broker.config.inline | fromYaml -}}
{{- end -}}
{{- $limits := get $parsed "serverLimits" -}}
{{- if and (kindIs "map" $limits) (hasKey $limits "shutdownGraceMs") -}}
{{- get $limits "shutdownGraceMs" | int64 -}}
{{- else if ne .Values.drainBudget.assumedBrokerShutdownGraceMs nil -}}
{{- .Values.drainBudget.assumedBrokerShutdownGraceMs | int64 -}}
{{- else if .Values.broker.configDirectory.configMap -}}
{{- fail "the chart cannot read shutdownGraceMs from a broker.configDirectory; set drainBudget.assumedBrokerShutdownGraceMs to the broker's configured shutdown grace in milliseconds" -}}
{{- else -}}
120000
{{- end -}}
{{- end -}}

{{- define "dekopon.gatewayShutdownGraceMs" -}}
{{- $parsed := dict -}}
{{- if .Values.gateway.config.inline -}}
{{- $parsed = .Values.gateway.config.inline | fromYaml -}}
{{- end -}}
{{- if hasKey $parsed "shutdownGraceMs" -}}
{{- get $parsed "shutdownGraceMs" | int64 -}}
{{- else if ne .Values.drainBudget.assumedGatewayShutdownGraceMs nil -}}
{{- .Values.drainBudget.assumedGatewayShutdownGraceMs | int64 -}}
{{- else if .Values.gateway.configDirectory.configMap -}}
{{- fail "the chart cannot read shutdownGraceMs from a gateway.configDirectory; set drainBudget.assumedGatewayShutdownGraceMs to the gateway's configured shutdown grace in milliseconds" -}}
{{- else -}}
120000
{{- end -}}
{{- end -}}

{{/* A skill name becomes the mount path the gateway loads by name, so keys follow the SkillId
grammar. */}}
{{- define "dekopon.validateSkills" -}}
{{- $problems := list -}}
{{- if hasKey .Values.configCheck.gateway "skillsConfigMap" -}}
{{- $problems = append $problems "configCheck.gateway.skillsConfigMap is removed; give each candidate skill its own ConfigMap as configCheck.gateway.skills.<skill>: {configMap, items?}" -}}
{{- end -}}
{{- range $name, $skills := dict "gateway.skills" .Values.gateway.skills "configCheck.gateway.skills" .Values.configCheck.gateway.skills -}}
{{- $shape := printf "%s.<skill>: {configMap, items?}" $name -}}
{{- if not (or (kindIs "map" $skills) (kindIs "invalid" $skills)) -}}
{{- $problems = append $problems (printf "%s must be a map keyed by skill name, %s" $name $shape) -}}
{{- else -}}
{{- range $skill, $entry := $skills -}}
{{- if kindIs "invalid" $entry -}}
{{- else if or (eq $skill "configMap") (eq $skill "items") -}}
{{- $problems = append $problems (printf "%s.%s is a removed single-ConfigMap key; give each skill its own ConfigMap as %s" $name $skill $shape) -}}
{{- else if or (gt (len $skill) 64) (not (regexMatch "^[a-z0-9]+(-[a-z0-9]+)*$" $skill)) -}}
{{- $problems = append $problems (printf "%s key %q is not a skill name: lowercase letters, digits and single inner hyphens, at most 64 characters" $name $skill) -}}
{{- else if or (not (kindIs "map" $entry)) (not (kindIs "string" $entry.configMap)) (not $entry.configMap) -}}
{{- $problems = append $problems (printf "%s.%s needs a non-empty configMap, %s" $name $skill $shape) -}}
{{- else if not (or (kindIs "slice" $entry.items) (kindIs "invalid" $entry.items)) -}}
{{- $problems = append $problems (printf "%s.%s.items must be a list of {key, path}, %s" $name $skill $shape) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $problems -}}
{{- fail (printf "skills are misconfigured: %s" (join "; " $problems)) -}}
{{- end -}}
{{- end -}}

{{/* Volume names count over the sorted skill names: a 64-byte name plus a prefix would pass the
63-byte volume-name limit. */}}
{{- define "dekopon.skillVolumes" -}}
{{- $volumes := list -}}
{{- range $skill, $entry := . -}}
{{- if not (kindIs "invalid" $entry) -}}
{{- $volumes = append $volumes (dict "volume" (printf "skills-%d" (len $volumes)) "skill" $skill "configMap" $entry.configMap "items" (default (list) $entry.items)) -}}
{{- end -}}
{{- end -}}
{{- toYaml $volumes -}}
{{- end -}}

{{/*
Startup guards. Every one of these is a configuration mistake whose only other symptom is a pod
that starts and then refuses to serve, which is much harder to read than a template error.
*/}}
{{- define "dekopon.validate" -}}
{{- if hasKey .Values.broker "httpBind" -}}
{{- fail "broker.httpBind is not supported" -}}
{{- end -}}
{{- range $retired := list "existingKeySecret" "existingKeySecretKey" "keyDir" "keyFileName" -}}
{{- if hasKey $.Values.providerStorage $retired -}}
{{- fail (printf "providerStorage.%s is not supported: provider storage has no namespace key; remove it and the key Secret" $retired) -}}
{{- end -}}
{{- end -}}
{{- $uid := .Values.podSecurityContext.runAsUser | int -}}
{{- if and (ne $uid 65532) (eq .Values.image.repository "ghcr.io/dekopon-agents/dekopon") -}}
{{- fail (printf "podSecurityContext.runAsUser is %d, but %s bakes /opt/dekopon/providers/*.wasm owned by 65532 and dekopon-brokerd loads a provider only when its owner equals the broker's own euid. Every provider would fail to load. Use 65532 for the broker; the gateway has a separate container identity." $uid .Values.image.repository) -}}
{{- end -}}

{{- if or (hasKey .Values.podSecurityContext "fsGroup") (ne $uid 65532) (ne (.Values.podSecurityContext.runAsGroup | int) 65532) -}}
{{- fail "chart isolation requires broker UID/GID 65532:65532 and no fsGroup" -}}
{{- end -}}
{{- if and .Values.console.enabled (not .Values.gateway.enabled) -}}
{{- fail "console.enabled needs gateway.enabled: the console reads the gateway's agent catalog" -}}
{{- end -}}
{{- if ne (toJson .Values.podSecurityContext.supplementalGroups) "[65534]" -}}
{{- fail "podSecurityContext.supplementalGroups must be [65534] for IPC only" -}}
{{- end -}}
{{- if and .Values.gateway.enabled .Values.gateway.config.inline (not .Values.gateway.configDirectory.configMap) -}}
{{- $gateway := .Values.gateway.config.inline | fromYaml -}}
{{- if ne (dig "broker" "serverUid" -1 $gateway | int) 65532 -}}
{{- fail "gateway config must explicitly pin broker.serverUid: 65532" -}}
{{- end -}}
{{- end -}}

{{- if .Values.broker.configDirectory.configMap -}}
{{- if or .Values.broker.config.inline .Values.broker.config.existingSecret .Values.broker.policies.inline .Values.broker.policies.existingSecret -}}
{{- fail "broker.configDirectory.configMap replaces broker.config and broker.policies: set broker.config.inline, broker.config.existingSecret, broker.policies.inline and broker.policies.existingSecret to empty" -}}
{{- end -}}
{{- else -}}
{{- if and .Values.broker.config.inline .Values.broker.config.existingSecret -}}
{{- fail "broker.config.inline and broker.config.existingSecret are mutually exclusive" -}}
{{- end -}}
{{- if and (not .Values.broker.config.inline) (not .Values.broker.config.existingSecret) -}}
{{- fail "a broker.yaml is required: set broker.config.inline, broker.config.existingSecret or broker.configDirectory.configMap" -}}
{{- end -}}
{{- end -}}
{{- if and .Values.gateway.configDirectory.configMap (not .Values.gateway.enabled) -}}
{{- fail "gateway.configDirectory.configMap has no effect without gateway.enabled" -}}
{{- end -}}

{{- if and .Values.broker.policies.inline .Values.broker.policies.existingSecret -}}
{{- fail "broker.policies.inline and broker.policies.existingSecret are mutually exclusive" -}}
{{- end -}}
{{- if and .Values.broker.secretMap.inline .Values.broker.secretMap.existingSecret -}}
{{- fail "broker.secretMap.inline and broker.secretMap.existingSecret are mutually exclusive" -}}
{{- end -}}

{{/* Only inline configuration can be inspected; an existing Secret is opaque here. */}}
{{- if .Values.broker.config.inline -}}
{{- if and (regexMatch "(?m)^[[:space:]]*policiesPath:" .Values.broker.config.inline) (not (include "dekopon.hasPolicies" .)) -}}
{{- fail "broker.config.inline names policiesPath but no policy set was supplied; set broker.policies.inline or broker.policies.existingSecret" -}}
{{- end -}}
{{- if and (regexMatch "(?m)^[[:space:]]*secretMapPath:" .Values.broker.config.inline) (not (include "dekopon.hasSecretMap" .)) -}}
{{- fail "broker.config.inline names secretMapPath but no secret map was supplied; set broker.secretMap.inline or broker.secretMap.existingSecret" -}}
{{- end -}}
{{- if and (regexMatch "(?m)^capabilities:" .Values.broker.config.inline) (not (include "dekopon.hasPolicies" .)) -}}
{{- fail "broker.config.inline declares capabilities but no policy set was supplied; dekopon-brokerd refuses to start with executable capabilities and no policy" -}}
{{- end -}}
{{/* The probe is an ordinary authenticated client, so an unmapped broker UID is a pod that starts,
answers every probe `unauthenticated`, and never becomes ready. */}}
{{- $config := .Values.broker.config.inline | fromYaml -}}
{{- $probeMapped := false -}}
{{- range (dig "identities" (list) $config) -}}
{{- if eq ((dig "uid" -1 .) | int) $uid -}}
{{- $probeMapped = true -}}
{{- end -}}
{{- end -}}
{{- if not $probeMapped -}}
{{- fail (printf "broker.config.inline identities must map the broker's own UID %d: the startup and readiness probes run dekopon-brokerd probe as that UID" $uid) -}}
{{- end -}}
{{- end -}}

{{- if .Values.gateway.enabled -}}
{{- if .Values.gateway.configDirectory.configMap -}}
{{- if or .Values.gateway.config.inline .Values.gateway.config.existingSecret -}}
{{- fail "gateway.configDirectory.configMap replaces gateway.config: set gateway.config.inline and gateway.config.existingSecret to empty" -}}
{{- end -}}
{{- else -}}
{{- if and .Values.gateway.config.inline .Values.gateway.config.existingSecret -}}
{{- fail "gateway.config.inline and gateway.config.existingSecret are mutually exclusive" -}}
{{- end -}}
{{- if and (not .Values.gateway.config.inline) (not .Values.gateway.config.existingSecret) -}}
{{- fail "gateway.enabled is true, so a gatewayd.yaml is required: set gateway.config.inline, gateway.config.existingSecret or gateway.configDirectory.configMap" -}}
{{- end -}}
{{- end -}}
{{- if and .Values.gateway.catalog.inline .Values.gateway.catalog.existingConfigMap -}}
{{- fail "gateway.catalog.inline and gateway.catalog.existingConfigMap are mutually exclusive" -}}
{{- end -}}
{{- if and (not .Values.gateway.catalog.inline) (not .Values.gateway.catalog.existingConfigMap) -}}
{{- fail "gateway.enabled is true, so an agent catalog is required: set gateway.catalog.inline or gateway.catalog.existingConfigMap" -}}
{{- end -}}
{{- end -}}

{{- if .Values.gateway.proxy.enabled -}}
{{- if not .Values.gateway.enabled -}}
{{- fail "gateway.proxy.enabled requires gateway.enabled" -}}
{{- end -}}
{{- $port := .Values.gateway.proxy.port -}}
{{- if or (not (or (kindIs "int" $port) (kindIs "int64" $port) (kindIs "float64" $port))) (not (regexMatch "^[0-9]+$" (toString $port))) (lt (int $port) 1) (gt (int $port) 65535) -}}
{{- fail "gateway.proxy.port must be an integer from 1 through 65535" -}}
{{- end -}}
{{- if not .Values.gateway.proxy.tlsSecret -}}
{{- fail "gateway.proxy.tlsSecret is required when gateway.proxy.enabled" -}}
{{- end -}}
{{- if .Values.gateway.config.inline -}}
{{- $gateway := .Values.gateway.config.inline | fromYaml -}}
{{- if not (hasKey $gateway "proxy") -}}
{{- fail "gateway.proxy.enabled requires a proxy: block in gatewayd.yaml" -}}
{{- end -}}
{{- $proxy := get $gateway "proxy" -}}
{{- if or (not (kindIs "map" $proxy)) (not (hasSuffix (printf ":%v" $port) (toString (get $proxy "bind")))) -}}
{{- fail "gateway.proxy.port must match gatewayd.yaml proxy.bind port" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and .Values.gateway.service.enabled (not .Values.gateway.enabled) -}}
{{- fail "gateway.service.enabled requires gateway.enabled; the broker has no TCP listener" -}}
{{- end -}}
{{- if .Values.gateway.service.enabled -}}
{{- $servicePort := .Values.gateway.service.port | int -}}
{{- if or (lt $servicePort 1) (gt $servicePort 65535) -}}
{{- fail (printf "gateway.service.port must be an integer from 1 through 65535, got %v" .Values.gateway.service.port) -}}
{{- end -}}
{{- if not (kindIs "map" .Values.gateway.service.annotations) -}}
{{- fail "gateway.service.annotations must be a map" -}}
{{- end -}}
{{- end -}}

{{- if include "dekopon.chatgptEnabled" . -}}
{{- if and .Values.gateway.chatgpt.inline .Values.gateway.chatgpt.existingSecret -}}
{{- fail "gateway.chatgpt.inline and gateway.chatgpt.existingSecret are mutually exclusive" -}}
{{- end -}}
{{- if and (not .Values.gateway.chatgpt.inline) (not .Values.gateway.chatgpt.existingSecret) -}}
{{- fail "gateway.chatgpt.enabled is true, so a credential is required: set gateway.chatgpt.inline or gateway.chatgpt.existingSecret. Produce one with `dekopon-gatewayd auth chatgpt export`." -}}
{{- end -}}
{{- if not (regexMatch "^[A-Za-z0-9._-]+$" .Values.gateway.chatgpt.subdir) -}}
{{- fail (printf "gateway.chatgpt.subdir must be one path segment joined onto paths.stateDir, got %q; the credential has to live on the claim" .Values.gateway.chatgpt.subdir) -}}
{{- end -}}
{{- if or (eq .Values.gateway.chatgpt.subdir ".") (eq .Values.gateway.chatgpt.subdir "..") -}}
{{- fail "gateway.chatgpt.subdir must not be . or .." -}}
{{- end -}}
{{- if eq .Values.gateway.chatgpt.subdir "config-check" -}}
{{- fail "gateway.chatgpt.subdir must not be config-check, the broker config-check directory: the config-check hook writes its candidate output there" -}}
{{- end -}}
{{- if not (regexMatch "^[A-Za-z0-9._-]+$" .Values.gateway.chatgpt.fileName) -}}
{{- fail (printf "gateway.chatgpt.fileName must be one path segment, got %q" .Values.gateway.chatgpt.fileName) -}}
{{- end -}}
{{- end -}}
{{- if and .Values.gateway.chatgpt.enabled (not .Values.gateway.enabled) -}}
{{- fail "gateway.chatgpt.enabled has no effect without gateway.enabled: the credential is read by dekopon-gatewayd, not by the broker" -}}
{{- end -}}

{{/* The broker's own ChatGPT family. Every problem is collected and reported together, because an
operator who fixes one only to be told about the next has to roll the release twice. */}}
{{- if include "dekopon.brokerChatgptEnabled" . -}}
{{- $problems := list -}}
{{- if and .Values.broker.chatgpt.inline .Values.broker.chatgpt.existingSecret -}}
{{- $problems = append $problems "broker.chatgpt.inline and broker.chatgpt.existingSecret are mutually exclusive" -}}
{{- end -}}
{{- if and (not .Values.broker.chatgpt.inline) (not .Values.broker.chatgpt.existingSecret) -}}
{{- $problems = append $problems "broker.chatgpt.enabled is true, so a credential is required: set broker.chatgpt.inline or broker.chatgpt.existingSecret. Produce one with `dekopon-gatewayd auth chatgpt login --auth-file <path>` and then `dekopon-gatewayd auth chatgpt export --expose-credential --auth-file <path>`." -}}
{{- end -}}
{{- if not (regexMatch "^[A-Za-z0-9._-]+$" .Values.broker.chatgpt.subdir) -}}
{{- $problems = append $problems (printf "broker.chatgpt.subdir must be one path segment joined onto paths.stateDir, got %q; the credential has to live on the claim" .Values.broker.chatgpt.subdir) -}}
{{- end -}}
{{- if or (eq .Values.broker.chatgpt.subdir ".") (eq .Values.broker.chatgpt.subdir "..") -}}
{{- $problems = append $problems "broker.chatgpt.subdir must not be . or .." -}}
{{- end -}}
{{- if eq .Values.broker.chatgpt.subdir "config-check" -}}
{{- $problems = append $problems "broker.chatgpt.subdir must not be config-check, the broker config-check directory: the config-check hook writes its candidate output there" -}}
{{- end -}}
{{- if not (regexMatch "^[A-Za-z0-9._-]+$" .Values.broker.chatgpt.fileName) -}}
{{- $problems = append $problems (printf "broker.chatgpt.fileName must be one path segment, got %q" .Values.broker.chatgpt.fileName) -}}
{{- end -}}
{{- if include "dekopon.chatgptEnabled" . -}}
{{- if eq .Values.broker.chatgpt.subdir .Values.gateway.chatgpt.subdir -}}
{{- $problems = append $problems (printf "broker.chatgpt.subdir and gateway.chatgpt.subdir are both %q. They are separate refresh-token families and must not share a directory: the refresh token rotates and the authorization server retires its predecessor, so two holders of one file eventually revoke the family for both." .Values.broker.chatgpt.subdir) -}}
{{- end -}}
{{- if eq (printf "broker-%s" .Values.broker.chatgpt.fileName) .Values.gateway.chatgpt.fileName -}}
{{- $problems = append $problems (printf "gateway.chatgpt.fileName %q collides with the projected source path of broker.chatgpt.fileName %q; rename one" .Values.gateway.chatgpt.fileName .Values.broker.chatgpt.fileName) -}}
{{- end -}}
{{- end -}}
{{- if $problems -}}
{{- fail (printf "broker.chatgpt is misconfigured: %s" (join "; " $problems)) -}}
{{- end -}}
{{- end -}}

{{- if ne .Values.gateway.journal.enabled .Values.gateway.assets.enabled -}}
{{- fail "gateway.journal.enabled and gateway.assets.enabled must be enabled together" -}}
{{- end -}}
{{- if and .Values.gateway.assets.enabled (not .Values.gateway.enabled) -}}
{{- fail "gateway.assets.enabled has no effect without gateway.enabled" -}}
{{- end -}}
{{- if include "dekopon.assetsEnabled" . -}}
{{- $problems := list -}}
{{- $subdir := .Values.gateway.assets.subdir -}}
{{- if or (not (regexMatch "^[A-Za-z0-9._-]+$" $subdir)) (eq $subdir ".") (eq $subdir "..") -}}
{{- $problems = append $problems "gateway.assets.subdir must be one non-dot path segment" -}}
{{- end -}}
{{- $taken := dict "broker config-check directory" "config-check" "gateway.journal.subdir" .Values.gateway.journal.subdir "gateway.wakes.subdir" .Values.gateway.wakes.subdir "gateway.chatgpt.subdir" .Values.gateway.chatgpt.subdir "broker.chatgpt.subdir" .Values.broker.chatgpt.subdir "broker.providerSet.subdir" .Values.broker.providerSet.subdir "broker.oauth2Records.subdir" .Values.broker.oauth2Records.subdir -}}
{{- range $name, $other := $taken -}}
{{- if eq $subdir $other -}}
{{- $problems = append $problems (printf "gateway.assets.subdir clashes with %s" $name) -}}
{{- end -}}
{{- end -}}
{{- $mount := .Values.gateway.assets.mountPath -}}
{{- if or (not (regexMatch "^/([A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+$" $mount)) (ne (clean $mount) $mount) -}}
{{- $problems = append $problems "gateway.assets.mountPath must be a canonical absolute path" -}}
{{- end -}}
{{- $journal := .Values.gateway.journal.mountPath -}}
{{- if or (eq $mount $journal) (hasPrefix (printf "%s/" $journal) $mount) (hasPrefix (printf "%s/" $mount) $journal) -}}
{{- $problems = append $problems "gateway.assets.mountPath must not equal, contain or be inside gateway.journal.mountPath" -}}
{{- end -}}
{{- if $problems -}}
{{- fail (printf "gateway.assets is misconfigured: %s" (join "; " $problems)) -}}
{{- end -}}
{{- end -}}

{{- if include "dekopon.journalEnabled" . -}}
{{- $problems := list -}}
{{- $subdir := .Values.gateway.journal.subdir -}}
{{- if or (not (regexMatch "^[A-Za-z0-9._-]+$" $subdir)) (eq $subdir ".") (eq $subdir "..") -}}
{{- $problems = append $problems (printf "gateway.journal.subdir must be one non-dot path segment joined onto paths.stateDir, got %q" $subdir) -}}
{{- end -}}
{{- if eq $subdir "config-check" -}}
{{- $problems = append $problems "gateway.journal.subdir must not be config-check, the broker config-check directory: the config-check hook writes its candidate output there" -}}
{{- end -}}
{{- $taken := dict "gateway.chatgpt.subdir" (and (include "dekopon.chatgptEnabled" .) .Values.gateway.chatgpt.subdir) "broker.chatgpt.subdir" (and (include "dekopon.brokerChatgptEnabled" .) .Values.broker.chatgpt.subdir) "broker.providerSet.subdir" (and (include "dekopon.providerSetEnabled" .) .Values.broker.providerSet.subdir) -}}
{{- range $name, $other := $taken -}}
{{- if eq $other $subdir -}}
{{- $problems = append $problems (printf "gateway.journal.subdir and %s are both %q; each daemon owns its own subtree of the claim" $name $subdir) -}}
{{- end -}}
{{- end -}}
{{- $mount := .Values.gateway.journal.mountPath -}}
{{- if or (not (regexMatch "^/([A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+$" $mount)) (ne (clean $mount) $mount) -}}
{{- $problems = append $problems (printf "gateway.journal.mountPath must be a canonical absolute path, got %q" $mount) -}}
{{- end -}}
{{- if $problems -}}
{{- fail (printf "gateway.journal is misconfigured: %s" (join "; " $problems)) -}}
{{- end -}}
{{- end -}}
{{- if and .Values.gateway.journal.enabled (not .Values.gateway.enabled) -}}
{{- fail "gateway.journal.enabled has no effect without gateway.enabled" -}}
{{- end -}}
{{- if include "dekopon.wakesEnabled" . -}}
{{- $problems := list -}}
{{- $subdir := .Values.gateway.wakes.subdir -}}
{{- if or (not (regexMatch "^[A-Za-z0-9._-]+$" $subdir)) (eq $subdir ".") (eq $subdir "..") -}}
{{- $problems = append $problems (printf "gateway.wakes.subdir must be one non-dot path segment joined onto paths.stateDir, got %q" $subdir) -}}
{{- end -}}
{{- if eq $subdir "config-check" -}}
{{- $problems = append $problems "gateway.wakes.subdir must not be config-check, the broker config-check directory: the config-check hook writes its candidate output there" -}}
{{- end -}}
{{- $taken := dict "gateway.journal.subdir" (and (include "dekopon.journalEnabled" .) .Values.gateway.journal.subdir) "gateway.chatgpt.subdir" (and (include "dekopon.chatgptEnabled" .) .Values.gateway.chatgpt.subdir) "broker.chatgpt.subdir" (and (include "dekopon.brokerChatgptEnabled" .) .Values.broker.chatgpt.subdir) "broker.providerSet.subdir" (and (include "dekopon.providerSetEnabled" .) .Values.broker.providerSet.subdir) -}}
{{- range $name, $other := $taken -}}
{{- if eq $other $subdir -}}
{{- $problems = append $problems (printf "gateway.wakes.subdir and %s are both %q; the journal would adopt and evict the wake file" $name $subdir) -}}
{{- end -}}
{{- end -}}
{{- $mount := .Values.gateway.wakes.mountPath -}}
{{- if or (not (regexMatch "^/([A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+$" $mount)) (ne (clean $mount) $mount) -}}
{{- $problems = append $problems (printf "gateway.wakes.mountPath must be a canonical absolute path, got %q" $mount) -}}
{{- end -}}
{{- if and (include "dekopon.journalEnabled" .) (eq $mount .Values.gateway.journal.mountPath) -}}
{{- $problems = append $problems "gateway.wakes.mountPath equals gateway.journal.mountPath; the journal would adopt and evict the wake file" -}}
{{- end -}}
{{- if $problems -}}
{{- fail (printf "gateway.wakes is misconfigured: %s" (join "; " $problems)) -}}
{{- end -}}
{{- end -}}
{{- if and .Values.gateway.wakes.enabled (not .Values.gateway.enabled) -}}
{{- fail "gateway.wakes.enabled has no effect without gateway.enabled" -}}
{{- end -}}

{{/* The managed provider set. Collected the same way broker.chatgpt's problems are, and for the
same reason: an operator who fixes one only to be told about the next has to roll twice. */}}
{{- if include "dekopon.providerSetEnabled" . -}}
{{- $problems := list -}}
{{- $subdir := .Values.broker.providerSet.subdir -}}
{{- if or (not (regexMatch "^[A-Za-z0-9._-]+$" $subdir)) (eq $subdir ".") (eq $subdir "..") -}}
{{- $problems = append $problems (printf "broker.providerSet.subdir must be one non-dot path segment joined onto paths.stateDir, got %q; the lock and the store have to live on the claim" $subdir) -}}
{{- end -}}
{{- if eq $subdir "config-check" -}}
{{- $problems = append $problems "broker.providerSet.subdir must not be config-check, the broker config-check directory: the config-check hook writes its candidate lock there and the running broker would restart onto it" -}}
{{- end -}}
{{- if and (include "dekopon.brokerChatgptEnabled" .) (eq $subdir .Values.broker.chatgpt.subdir) -}}
{{- $problems = append $problems (printf "broker.providerSet.subdir and broker.chatgpt.subdir are both %q; they are separate subtrees of one claim and the broker would mount the same directory twice" $subdir) -}}
{{- end -}}
{{- if and (include "dekopon.chatgptEnabled" .) (eq $subdir .Values.gateway.chatgpt.subdir) -}}
{{- $problems = append $problems (printf "broker.providerSet.subdir is %q, the gateway's ChatGPT subdirectory; the init container would hand the gateway's rotating credential to the broker's UID and the gateway could no longer write its own refreshed token" $subdir) -}}
{{- end -}}
{{- $mount := .Values.broker.providerSet.mountPath -}}
{{- if or (not (regexMatch "^/([A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+$" $mount)) (ne (clean $mount) $mount) -}}
{{- $problems = append $problems (printf "broker.providerSet.mountPath must be a canonical absolute path of safe non-dot segments with no repeated or trailing slash, got %q" $mount) -}}
{{- else -}}
{{/* Only the broker's own mounts. paths.stateDir is deliberately absent: the broker does not mount
the claim root, and the whole point of the default is a path underneath it. */}}
{{- $brokerMounts := dict "brokerAssets.rootPath" .Values.brokerAssets.rootPath "paths.configDir" .Values.paths.configDir "paths.runtimeDir" .Values.paths.runtimeDir "temporary directory" "/tmp" "packaged default providers" "/opt/dekopon/providers" "packaged optional providers" "/opt/dekopon/optional-providers" "packaged executables" "/usr/local/bin" "packaged documentation" "/usr/share/doc/dekopon" -}}
{{- if include "dekopon.brokerChatgptEnabled" . -}}
{{- $_ := set $brokerMounts "the broker ChatGPT credential directory" (include "dekopon.brokerChatgptDir" .) -}}
{{- end -}}
{{- if .Values.providerStorage.enabled -}}
{{- $_ := set $brokerMounts "providerStorage.rootPath" .Values.providerStorage.rootPath -}}
{{- end -}}
{{- range $source := .Values.broker.secretSourceVolumes -}}
{{- $_ := set $brokerMounts (printf "broker secret source %s" $source.name) $source.mountPath -}}
{{- end -}}
{{- range $name, $path := $brokerMounts -}}
{{- if or (eq (clean $mount) (clean $path)) (hasPrefix (printf "%s/" (clean $mount)) (clean $path)) (hasPrefix (printf "%s/" (clean $path)) (clean $mount)) -}}
{{- $problems = append $problems (printf "broker.providerSet.mountPath (%s) must not equal, contain, or be contained by %s (%s); two overlapping mounts in one container shadow each other" $mount $name $path) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $problems -}}
{{- fail (printf "broker.providerSet is misconfigured: %s" (join "; " $problems)) -}}
{{- end -}}
{{- end -}}

{{/* The containers stop in SEQUENCE, so the pod's grace is the sum of the gateway's wait for a pause
and both drains, not the largest of them. Whichever daemon is still draining when the grace expires
is SIGKILLed, and for the broker that lands mid-invocation. */}}
{{- $brokerGraceMs := include "dekopon.brokerShutdownGraceMs" . | int64 -}}
{{- $gatewayGraceMs := int64 0 -}}
{{- $waitSeconds := int64 0 -}}
{{- if .Values.gateway.enabled -}}
{{- $waitSeconds = .Values.gateway.shutdownWaitSeconds | int64 -}}
{{- $gatewayGraceMs = include "dekopon.gatewayShutdownGraceMs" . | int64 -}}
{{- end -}}
{{- $bufferSeconds := .Values.drainBudget.bufferSeconds | int64 -}}
{{- $requiredMs := add $brokerGraceMs $gatewayGraceMs (mul (add $waitSeconds $bufferSeconds) 1000) -}}
{{- $requiredSeconds := div (add $requiredMs 999) 1000 -}}
{{- $budgetSeconds := .Values.terminationGracePeriodSeconds | int64 -}}
{{- if lt (mul $budgetSeconds 1000) $requiredMs -}}
{{- $drains := printf "dekopon-brokerd drains for %d ms" $brokerGraceMs -}}
{{- if .Values.gateway.enabled -}}
{{- $drains = printf "dekopon-gatewayd waits up to %d s for a pause (gateway.shutdownWaitSeconds), drains for %d ms and then %s" $waitSeconds $gatewayGraceMs $drains -}}
{{- end -}}
{{- fail (printf "terminationGracePeriodSeconds is %d, but the containers stop in sequence: %s, and drainBudget.bufferSeconds adds %d s for SIGTERM delivery, telemetry flush, and the sidecar stop that only begins once the gateway's container is gone. That needs %d seconds. At %d the kubelet SIGKILLs whichever daemon is still draining, which for the broker is mid-invocation. Raise terminationGracePeriodSeconds to %d, or lower gateway.shutdownWaitSeconds or a shutdownGraceMs." $budgetSeconds $drains $bufferSeconds $requiredSeconds $budgetSeconds $requiredSeconds) -}}
{{- end -}}

{{- include "dekopon.validateSkills" . -}}

{{- $chartPaths := dict "paths.skillsDir" .Values.paths.skillsDir "brokerAssets.rootPath" .Values.brokerAssets.rootPath "paths.gatewayConfigDir" .Values.paths.gatewayConfigDir "paths.configDir" .Values.paths.configDir "paths.runtimeDir" .Values.paths.runtimeDir "paths.stateDir" .Values.paths.stateDir "paths.catalogDir" .Values.paths.catalogDir -}}
{{- range $name, $path := $chartPaths -}}
{{- if or (not (regexMatch "^/([A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+$" $path)) (ne (clean $path) $path) -}}
{{- fail (printf "%s must be a canonical absolute path of safe non-dot segments with no repeated or trailing slash, got %q" $name $path) -}}
{{- end -}}
{{- range $segment := splitList "/" $path -}}
{{- if or (eq $segment ".") (eq $segment "..") -}}
{{- fail (printf "%s must not contain . or .. segments, got %q" $name $path) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $leftName, $leftPath := $chartPaths -}}
{{- range $rightName, $rightPath := $chartPaths -}}
{{- if and (ne $leftName $rightName) (or (eq (clean $leftPath) (clean $rightPath)) (hasPrefix (printf "%s/" (clean $leftPath)) (clean $rightPath)) (hasPrefix (printf "%s/" (clean $rightPath)) (clean $leftPath))) -}}
{{- fail (printf "%s (%s) and %s (%s) must not overlap; separate volume mounts would shadow files" $leftName $leftPath $rightName $rightPath) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- $records := .Values.broker.oauth2Records -}}
{{- if eq $records.subdir "config-check" -}}
{{- fail "broker.oauth2Records.subdir must not be config-check, the broker config-check directory: the config-check hook writes its candidate output there" -}}
{{- end -}}
{{- if or (not (regexMatch "^[A-Za-z0-9_-][A-Za-z0-9._-]*$" $records.subdir)) (eq $records.subdir .Values.broker.chatgpt.subdir) (eq $records.subdir .Values.gateway.chatgpt.subdir) (eq $records.subdir .Values.broker.providerSet.subdir) (eq $records.subdir .Values.gateway.journal.subdir) (eq $records.subdir .Values.gateway.wakes.subdir) -}}
{{- fail "broker.oauth2Records.subdir must be a distinct non-dot state-claim segment" -}}
{{- end -}}
{{- if or (not (regexMatch "^/([A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+$" $records.mountPath)) (ne (clean $records.mountPath) $records.mountPath) (not (hasPrefix (printf "%s/" .Values.paths.stateDir) $records.mountPath)) -}}
{{- fail "broker.oauth2Records.mountPath must be a canonical path below paths.stateDir" -}}
{{- end -}}
{{- range $name, $path := dict "broker provider set" .Values.broker.providerSet.mountPath "broker ChatGPT" (include "dekopon.brokerChatgptDir" .) "gateway ChatGPT" (include "dekopon.chatgptDir" .) -}}
{{- if or (eq (clean $records.mountPath) (clean $path)) (hasPrefix (printf "%s/" (clean $records.mountPath)) (clean $path)) (hasPrefix (printf "%s/" (clean $path)) (clean $records.mountPath)) -}}
{{- fail (printf "broker.oauth2Records.mountPath overlaps %s" $name) -}}
{{- end -}}
{{- end -}}
{{- $bootstrapNames := dict "broker.yaml" true "policies.cedar" true "secret-map.yaml" true "gatewayd.yaml" true "broker.d" true -}}
{{- range (include "dekopon.seedFiles" . | fromYamlArray) -}}
{{- $_ := set $bootstrapNames .source true -}}
{{- end -}}
{{- range .Values.broker.secretBootstrapFiles -}}
{{- if or (not .file) (not .existingSecret) (not .existingSecretKey) -}}
{{- fail "each broker.secretBootstrapFiles entry requires file, existingSecret, and existingSecretKey" -}}
{{- end -}}
{{- if or (not (regexMatch "^[A-Za-z0-9._-]+$" .file)) (eq .file ".") (eq .file "..") -}}
{{- fail (printf "broker secret bootstrap file %q must be one non-dot path segment" .file) -}}
{{- end -}}
{{- if hasKey $bootstrapNames .file -}}
{{- fail (printf "broker secret bootstrap file %q collides with another managed file" .file) -}}
{{- end -}}
{{- $_ := set $bootstrapNames .file true -}}
{{- end -}}

{{- $secretSourceNames := dict "broker-config-directory" true "broker-assets" true "gateway-config" true "gateway-tmp" true "config-source" true "config" true "runtime" true "state" true "tmp" true "catalog" true "provider-storage" true -}}
{{- range .Values.broker.privateFiles -}}
{{- if or (not .file) (not .existingSecret) (not .existingSecretKey) (not (regexMatch "^[A-Za-z0-9_-][A-Za-z0-9._-]*$" .file)) -}}
{{- fail "each broker.privateFiles entry requires a safe file segment, existingSecret and existingSecretKey" -}}
{{- end -}}
{{- if hasKey $bootstrapNames (printf "private-%s" .file) -}}
{{- fail (printf "broker private file %q collides with another managed file" .file) -}}
{{- end -}}
{{- $_ := set $bootstrapNames (printf "private-%s" .file) true -}}
{{- end -}}
{{- range .Values.broker.secretSourceVolumes -}}
{{- $source := . -}}
{{- if or (not .name) (not .mountPath) (not (kindIs "map" .volume)) -}}
{{- fail "each broker.secretSourceVolumes entry requires name, mountPath, and a volume map" -}}
{{- end -}}
{{- if hasKey $secretSourceNames .name -}}
{{- fail (printf "broker.secretSourceVolumes duplicates name %q" .name) -}}
{{- end -}}
{{- if regexMatch "^skills-[0-9]+$" .name -}}
{{- fail (printf "broker.secretSourceVolumes name %q is reserved for skill volumes" .name) -}}
{{- end -}}
{{- $_ := set $secretSourceNames .name true -}}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" .name)) (gt (len .name) 63) -}}
{{- fail (printf "broker.secretSourceVolumes name %q is not a DNS label" .name) -}}
{{- end -}}
{{- if or (not (hasPrefix "/" .mountPath)) (ne (clean .mountPath) .mountPath) -}}
{{- fail (printf "broker secret source mountPath must be canonical absolute, got %q" .mountPath) -}}
{{- end -}}
{{- range $pathName, $path := $chartPaths -}}
{{- if or (eq (clean $source.mountPath) (clean $path)) (hasPrefix (printf "%s/" (clean $source.mountPath)) (clean $path)) (hasPrefix (printf "%s/" (clean $path)) (clean $source.mountPath)) -}}
{{- fail (printf "broker secret source %s mountPath %s overlaps %s (%s)" $source.name $source.mountPath $pathName $path) -}}
{{- end -}}
{{- end -}}
{{- range $pathName, $path := dict "temporary directory" "/tmp" "packaged default providers" "/opt/dekopon/providers" "packaged optional providers" "/opt/dekopon/optional-providers" "packaged executables" "/usr/local/bin" "packaged documentation" "/usr/share/doc/dekopon" -}}
{{- if or (eq (clean $source.mountPath) $path) (hasPrefix (printf "%s/" (clean $source.mountPath)) $path) (hasPrefix (printf "%s/" $path) (clean $source.mountPath)) -}}
{{- fail (printf "broker secret source %s mountPath %s overlaps chart/image-owned %s (%s)" $source.name $source.mountPath $pathName $path) -}}
{{- end -}}
{{- end -}}
{{- if $.Values.providerStorage.enabled -}}
{{- $storageRootPath := $.Values.providerStorage.rootPath -}}
{{- if or (eq (clean $source.mountPath) (clean $storageRootPath)) (hasPrefix (printf "%s/" (clean $source.mountPath)) (clean $storageRootPath)) (hasPrefix (printf "%s/" (clean $storageRootPath)) (clean $source.mountPath)) -}}
{{- fail (printf "broker secret source %s mountPath %s overlaps providerStorage.rootPath (%s)" $source.name $source.mountPath $storageRootPath) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- range $leftIndex, $left := .Values.broker.secretSourceVolumes -}}
{{- range $rightIndex, $right := $.Values.broker.secretSourceVolumes -}}
{{- if and (lt $leftIndex $rightIndex) (or (eq (clean $left.mountPath) (clean $right.mountPath)) (hasPrefix (printf "%s/" (clean $left.mountPath)) (clean $right.mountPath)) (hasPrefix (printf "%s/" (clean $right.mountPath)) (clean $left.mountPath))) -}}
{{- fail (printf "broker secret source mounts %s (%s) and %s (%s) must not overlap" $left.name $left.mountPath $right.name $right.mountPath) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- if .Values.providerStorage.enabled -}}
{{- if eq (include "dekopon.providerStorageClaimName" .) (include "dekopon.stateClaimName" .) -}}
{{- fail "provider storage and the state claim must use distinct PersistentVolumeClaims" -}}
{{- end -}}
{{- $storagePath := .Values.providerStorage.rootPath -}}
{{- if or (not (regexMatch "^/([A-Za-z0-9._-]+/)*[A-Za-z0-9._-]+$" $storagePath)) (ne (clean $storagePath) $storagePath) -}}
{{- fail (printf "providerStorage.rootPath must be a canonical absolute path of safe non-empty segments with no repeated or trailing slash, got %q" $storagePath) -}}
{{- end -}}
{{- range $segment := splitList "/" $storagePath -}}
{{- if or (eq $segment ".") (eq $segment "..") -}}
{{- fail (printf "providerStorage.rootPath must not contain . or .. segments, got %q" $storagePath) -}}
{{- end -}}
{{- end -}}
{{- $ownedMounts := dict "brokerAssets.rootPath" (clean .Values.brokerAssets.rootPath) "paths.gatewayConfigDir" (clean .Values.paths.gatewayConfigDir) "paths.configDir" (clean .Values.paths.configDir) "paths.runtimeDir" (clean .Values.paths.runtimeDir) "paths.stateDir" (clean .Values.paths.stateDir) "paths.catalogDir" (clean .Values.paths.catalogDir) "temporary directory" "/tmp" "projected configuration source" "/dekopon-source" "packaged default providers" "/opt/dekopon/providers" "packaged optional providers" "/opt/dekopon/optional-providers" "packaged executables" "/usr/local/bin" "packaged documentation" "/usr/share/doc/dekopon" -}}
{{- $_ := set $ownedMounts "paths.skillsDir" (clean .Values.paths.skillsDir) -}}
{{- range $ownedName, $ownedPath := $ownedMounts -}}
{{- if or (eq (clean $storagePath) $ownedPath) (hasPrefix (printf "%s/" (clean $storagePath)) $ownedPath) (hasPrefix (printf "%s/" $ownedPath) (clean $storagePath)) -}}
{{- fail (printf "providerStorage.rootPath (%s) must not equal, contain, or be contained by chart-owned %s (%s); overlapping volume mounts shadow files" $storagePath $ownedName $ownedPath) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- range $pathName, $path := $chartPaths -}}
{{- range $ownedName, $ownedPath := dict "temporary directory" "/tmp" "projected configuration source" "/dekopon-source" "packaged default providers" "/opt/dekopon/providers" "packaged optional providers" "/opt/dekopon/optional-providers" "packaged executables" "/usr/local/bin" "packaged documentation" "/usr/share/doc/dekopon" -}}
{{- if or (eq (clean $path) $ownedPath) (hasPrefix (printf "%s/" (clean $path)) $ownedPath) (hasPrefix (printf "%s/" $ownedPath) (clean $path)) -}}
{{- fail (printf "%s (%s) must not overlap chart/image-owned %s (%s)" $pathName $path $ownedName $ownedPath) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The broker container. Emitted either as a native sidecar (an initContainer with
restartPolicy: Always, so it starts and passes its startup probe before dekopon-gatewayd runs and is torn
down after dekopon-gatewayd stops) or, when the gateway is disabled, as the pod's only regular container.
Arguments: dict "ctx" $ "sidecar" bool
*/}}
{{- define "dekopon.brokerContainer" -}}
{{- $ := .ctx -}}
- name: broker
  {{- if .sidecar }}
  # Native sidecar. This is the ordering primitive: Kubernetes does not start dekopon-gatewayd until this
  # container's startup probe succeeds, and it terminates this container only after dekopon-gatewayd has
  # stopped. Without it the gateway races the broker, and dekopon-gatewayd exits non-zero when the socket
  # is absent, so the pod would crash-loop its way to a working state.
  restartPolicy: Always
  {{- end }}
  image: {{ include "dekopon.image" $ }}
  imagePullPolicy: {{ $.Values.image.pullPolicy }}
  terminationMessagePolicy: File
  # No ENTRYPOINT in the image: the command selects which of the four binaries runs.
  command: ["dekopon-brokerd"]
  args: ["--config", "{{ $.Values.paths.configDir }}/{{ if $.Values.broker.configDirectory.configMap }}broker.d{{ else }}broker.yaml{{ end }}"{{- range include "dekopon.runtimeArgs" (dict "ctx" $ "daemon" "broker") | fromJsonArray }}, {{ . | quote }}{{- end }}]
  securityContext:
    {{- toYaml (mergeOverwrite (deepCopy $.Values.securityContext) (dict "runAsUser" ($.Values.podSecurityContext.runAsUser | int) "runAsGroup" ($.Values.podSecurityContext.runAsGroup | int))) | nindent 4 }}
  env:
{{- if $.Values.broker.providerSync.enabled }}
    {{- include "dekopon.podIdEnv" $ | nindent 4 }}
{{- end }}
{{- if $.Values.otlp.caBundle.configMap }}
    - name: OTEL_EXPORTER_OTLP_CERTIFICATE
      value: /etc/dekopon-otlp/ca.pem
{{- end }}
    {{- with $.Values.broker.env }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  {{- with $.Values.broker.envFrom }}
  envFrom:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  # Both probes are a real broker client over the real socket. `capabilities` is evaluated from
  # policy and the constraint catalog and emits no audit record.
  startupProbe:
    exec:
      command: ["dekopon-brokerd"{{- range include "dekopon.runtimeArgs" (dict "ctx" $ "daemon" "broker") | fromJsonArray }}, {{ . | quote }}{{- end }}, "probe", "--socket", "{{ $.Values.paths.runtimeDir }}/broker.sock"]
    {{- toYaml $.Values.broker.startupProbe | nindent 4 }}
  readinessProbe:
    exec:
      command: ["dekopon-brokerd"{{- range include "dekopon.runtimeArgs" (dict "ctx" $ "daemon" "broker") | fromJsonArray }}, {{ . | quote }}{{- end }}, "probe", "--socket", "{{ $.Values.paths.runtimeDir }}/broker.sock"]
    {{- toYaml $.Values.broker.readinessProbe | nindent 4 }}
  resources:
    {{- toYaml $.Values.broker.resources | nindent 4 }}
  volumeMounts:
    - name: config
      mountPath: {{ $.Values.paths.configDir }}
      readOnly: true
{{- if $.Values.broker.configDirectory.configMap }}
    - name: broker-config-directory
      mountPath: {{ $.Values.paths.configDir }}/broker.d
      readOnly: true
{{- end }}
{{- if include "dekopon.brokerProjectedFiles" $ }}
    - name: {{ include "dekopon.unusedVolumeName" (dict "ctx" $ "base" "broker-config-projection") }}
      mountPath: {{ $.Values.paths.configDir }}/.@live
      readOnly: true
{{- end }}
    - name: runtime
      mountPath: {{ $.Values.paths.runtimeDir }}
{{- if include "dekopon.brokerChatgptEnabled" $ }}
    # Only the broker-owned credential subdirectory, writable for token rotation — the same shape
    # the gateway gets for its own family. The gateway mounts neither this directory nor the claim
    # as a whole.
    - name: state
      mountPath: {{ include "dekopon.brokerChatgptDir" $ }}
      subPath: {{ $.Values.broker.chatgpt.subdir }}
{{- end }}
    - name: state
      mountPath: {{ $.Values.broker.oauth2Records.mountPath }}
      subPath: {{ $.Values.broker.oauth2Records.subdir }}
{{- if include "dekopon.providerSetEnabled" $ }}
    # The managed provider set, and only it: the generated lock and the content-addressed blob
    # store `dekopon-brokerd provider sync` wrote onto the claim before this pod rolled. A second
    # subPath view of the same claim, a sibling of the credential directory rather than a child of
    # it, so the claim root stays unmounted here and unreachable from the gateway.
    # The broker only reads these: it checks every blob's length and SHA-256 against the lock on the
    # same read it hands to Wasmtime.
    - name: state
      mountPath: {{ $.Values.broker.providerSet.mountPath }}
      subPath: {{ $.Values.broker.providerSet.subdir }}
{{- end }}
{{- range $.Values.broker.secretSourceVolumes }}
    - name: {{ .name }}
      mountPath: {{ .mountPath }}
      readOnly: true
{{- end }}
{{- if $.Values.providerStorage.enabled }}
    - name: provider-storage
      mountPath: {{ $.Values.providerStorage.rootPath }}
{{- end }}
{{- if $.Values.otlp.caBundle.configMap }}
    - name: otlp-ca
      mountPath: /etc/dekopon-otlp
      readOnly: true
{{- end }}
    - name: broker-assets
      mountPath: {{ $.Values.brokerAssets.rootPath }}
    - name: tmp
      mountPath: /tmp
{{- end -}}

{{- define "dekopon.runtimeArgs" -}}
{{- $runtime := default dict (index .ctx.Values .daemon).runtime -}}
{{- $flags := dict "workerThreads" "worker-threads" "blockingThreads" "blocking-threads" "blockingKeepAlive" "blocking-keep-alive" -}}
{{- if eq .daemon "broker" -}}
{{- $_ := set $flags "cpuThreads" "cpu-threads" -}}
{{- else -}}
{{- $_ := set $flags "shellThreads" "shell-threads" -}}
{{- end -}}
{{- $args := list -}}
{{- range $key, $flag := $flags -}}
{{- if and (hasKey $runtime $key) (ne (get $runtime $key) nil) -}}
{{- $args = append $args (printf "--%s=%v" $flag (get $runtime $key)) -}}
{{- end -}}
{{- end -}}
{{- toJson $args -}}
{{- end -}}
