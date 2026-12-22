{{/*
Expand the name of the chart.
*/}}
{{- define "brr.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Fully qualified app name, truncated to 63 characters.
*/}}
{{- define "brr.fullname" -}}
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
Chart name and version for the chart label.
*/}}
{{- define "brr.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels applied to all resources.
*/}}
{{- define "brr.labels" -}}
helm.sh/chart: {{ include "brr.chart" . }}
{{ include "brr.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels shared across all shards.
*/}}
{{- define "brr.selectorLabels" -}}
app.kubernetes.io/name: {{ include "brr.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Per-shard labels. Call with (dict "root" $ "shardIndex" $i).
*/}}
{{- define "brr.shardLabels" -}}
{{ include "brr.labels" .root }}
brr.dev/shard: {{ .shardIndex | quote }}
{{- end }}

{{/*
Per-shard selector labels. Call with (dict "root" $ "shardIndex" $i).
*/}}
{{- define "brr.shardSelectorLabels" -}}
{{ include "brr.selectorLabels" .root }}
brr.dev/shard: {{ .shardIndex | quote }}
{{- end }}

{{/*
ServiceAccount name.
*/}}
{{- define "brr.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "brr.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Shard resource name. Call with (dict "root" $ "shardIndex" $i).
*/}}
{{- define "brr.shardName" -}}
{{- printf "%s-shard-%s" (include "brr.fullname" .root) (toString .shardIndex) }}
{{- end }}

{{/*
Build the brr config.toml content for a shard.
Call with (dict "root" $ "shardIndex" $i).
Returns raw TOML text.

Only required values and K8s-specific overrides are emitted unconditionally.
Everything else is conditional so the server's built-in defaults apply.
*/}}
{{- define "brr.configToml" -}}
{{- $root := .root }}
{{- $fullname := include "brr.fullname" $root }}
{{- $shardCount := int $root.Values.shards }}
shard_id = {{ .shardIndex | int }}
{{/* Legacy Helm keys remain supported. Canonical server values win per key. */}}
{{- $server := mergeOverwrite (dict) ($root.Values.config.redis | default dict) ($root.Values.config.valkey | default dict) ($root.Values.config.server | default dict) }}
{{- $hasServer := or (and $server $server.bind) (and $server $server.maxConnections) (and $server (hasKey $server "propagationDelaySecs")) (and $server (hasKey $server "drainTimeoutSecs")) (and $server $server.writeTimeoutSecs) (and $server $server.readTimeoutSecs) (and $server $server.maxPipelineDepth) (and $server $server.clientOutputBufferLimit) (and $server $server.clientStallTimeoutSecs) (and $server $server.keepaliveSecs) (and $server (hasKey $server "chunkYield")) (and $server $server.chunkYieldBudget) (and $server $server.uringEventInterval) }}
{{- if $hasServer }}

[server]
{{- if $server.bind }}
bind = {{ $server.bind | quote }}
{{- end }}
{{- if $server.maxConnections }}
max_connections = {{ $server.maxConnections | int }}
{{- end }}
{{- if hasKey $server "propagationDelaySecs" }}
propagation_delay_secs = {{ $server.propagationDelaySecs | int }}
{{- end }}
{{- if hasKey $server "drainTimeoutSecs" }}
drain_timeout_secs = {{ $server.drainTimeoutSecs | int }}
{{- end }}
{{- if $server.writeTimeoutSecs }}
write_timeout_secs = {{ $server.writeTimeoutSecs | int }}
{{- end }}
{{- if $server.readTimeoutSecs }}
read_timeout_secs = {{ $server.readTimeoutSecs | int }}
{{- end }}
{{- if $server.maxPipelineDepth }}
max_pipeline_depth = {{ $server.maxPipelineDepth | int }}
{{- end }}
{{- if $server.clientOutputBufferLimit }}
client_output_buffer_limit = {{ $server.clientOutputBufferLimit | int }}
{{- end }}
{{- if $server.clientStallTimeoutSecs }}
client_stall_timeout_secs = {{ $server.clientStallTimeoutSecs | int }}
{{- end }}
{{- if $server.keepaliveSecs }}
keepalive_secs = {{ $server.keepaliveSecs | int }}
{{- end }}
{{- if hasKey $server "chunkYield" }}
{{- if not (kindIs "bool" $server.chunkYield) }}
{{- fail "config.server.chunkYield must be a YAML boolean (true/false), not a number or string" }}
{{- end }}
chunk_yield = {{ $server.chunkYield }}
{{- end }}
{{- if $server.chunkYieldBudget }}
chunk_yield_budget = {{ $server.chunkYieldBudget | int }}
{{- end }}
{{- if $server.uringEventInterval }}
uring_event_interval = {{ $server.uringEventInterval | int }}
{{- end }}
{{- end }}
{{- $status := $root.Values.config.status }}
{{- if and $status $status.bind }}

[status]
bind = {{ $status.bind | quote }}
{{- end }}

{{- $storage := $root.Values.config.storage | default dict }}

[storage]
manifest_path = {{ tpl (required "config.storage.manifestPath is required (e.g. s3://my-bucket/brr/manifests/)" $storage.manifestPath) $root | quote }}
{{- if $storage.dataDir }}
data_dir = {{ $storage.dataDir | quote }}
{{- end }}
{{- if $storage.metadataPath }}
metadata_path = {{ $storage.metadataPath | quote }}
{{- end }}
{{- if $storage.pollIntervalSecs }}
poll_interval_secs = {{ $storage.pollIntervalSecs | int }}
{{- end }}
{{- if $storage.downloadConcurrency }}
download_concurrency = {{ $storage.downloadConcurrency | int }}
{{- end }}
{{- if $storage.downloadGlobalRangeConcurrency }}
download_global_range_concurrency = {{ $storage.downloadGlobalRangeConcurrency | int }}
{{- end }}
{{- if $storage.downloadVerifyConcurrency }}
download_verify_concurrency = {{ $storage.downloadVerifyConcurrency | int }}
{{- end }}
{{- if $storage.progressiveActivationSteadyState }}
progressive_activation_steady_state = {{ $storage.progressiveActivationSteadyState }}
{{- end }}
{{- if $storage.activationIntervalSteadyStateMs }}
activation_interval_steady_state_ms = {{ $storage.activationIntervalSteadyStateMs | int }}
{{- end }}
{{- if $storage.downloadConcurrencySteadyState }}
download_concurrency_steady_state = {{ $storage.downloadConcurrencySteadyState | int }}
{{- end }}
{{- if and (hasKey $storage "downloadIntraFileFanoutSteadyState") (ne $storage.downloadIntraFileFanoutSteadyState nil) }}
download_intra_file_fanout_steady_state = {{ $storage.downloadIntraFileFanoutSteadyState | int }}
{{- end }}
{{- if and (hasKey $storage "enableMmap") (ne $storage.enableMmap nil) }}
{{- if not (kindIs "bool" $storage.enableMmap) }}
{{- fail "config.storage.enableMmap must be a YAML boolean (true/false), not a number or string" }}
{{- end }}
enable_mmap = {{ $storage.enableMmap }}
{{- end }}
{{- if $storage.directIo }}
direct_io = true
{{- end }}
{{- if hasKey $storage "verifyChecksums" }}
verify_checksums = {{ $storage.verifyChecksums }}
{{- end }}
{{- if hasKey $storage "useBloomFilters" }}
use_bloom_filters = {{ $storage.useBloomFilters }}
{{- end }}
{{- if hasKey $storage "bloomFiltersFirst" }}
{{- if not (kindIs "bool" $storage.bloomFiltersFirst) }}
{{- fail "config.storage.bloomFiltersFirst must be a YAML boolean (true/false), not a number or string" }}
{{- end }}
bloom_filters_first = {{ $storage.bloomFiltersFirst }}
{{- end }}
{{- if $storage.storageCapacity }}
storage_capacity = {{ $storage.storageCapacity | quote }}
{{- end }}
{{- if $storage.maxValueSize }}
max_value_size = {{ $storage.maxValueSize | quote }}
{{- end }}

{{- /*
The startup override is left out of the pod checksum (forChecksum) so that
flipping it updates the ConfigMap without restarting healthy pods.
*/}}
{{- $reconciler := $root.Values.config.reconciler | default dict }}
{{- $ignoreMissingLimit := and (eq (toString $reconciler.startupIgnoreMissingLimit) "true") (not .forChecksum) }}
{{- $reconcilerKeys := dict "removalGraceSecs" "removal_grace_secs" "removalBulkMaxKeyspaces" "removal_bulk_max_keyspaces" "removalBulkMaxPercent" "removal_bulk_max_percent" "removalBulkGraceSecs" "removal_bulk_grace_secs" "startupMaxMissingKeyspaces" "startup_max_missing_keyspaces" "startupMaxMissingPercent" "startup_max_missing_percent" "startupFailedLoadWaitSecs" "startup_failed_load_wait_secs" }}
{{- $reconcilerSet := list }}
{{- range $value, $key := $reconcilerKeys }}
{{- if hasKey $reconciler $value }}
{{- $setting := get $reconciler $value }}
{{- $invalid := printf "config.reconciler.%s must be a whole number, got %v" $value $setting }}
{{- if eq (typeOf $setting) "json.Number" }}
{{- if not (regexMatch "^[0-9]+$" (toString $setting)) }}
{{- fail $invalid }}
{{- end }}
{{- $reconcilerSet = append $reconcilerSet (printf "%s = %s" $key (toString $setting)) }}
{{- else }}
{{- if not (or (kindIs "int" $setting) (kindIs "int64" $setting) (kindIs "float64" $setting)) }}
{{- fail $invalid }}
{{- end }}
{{- if or (lt (float64 $setting) 0.0) (ne (float64 (int64 $setting)) (float64 $setting)) }}
{{- fail $invalid }}
{{- end }}
{{- $reconcilerSet = append $reconcilerSet (printf "%s = %d" $key (int64 $setting)) }}
{{- end }}
{{- end }}
{{- end }}
{{- if or $reconcilerSet $ignoreMissingLimit }}
{{- if regexMatch "(?m)^[ \\t]*\\[[ \\t]*(reconciler|\"reconciler\"|'reconciler')[ \\t]*\\]" (default "" $root.Values.config.extraToml) }}
{{- fail "set reconciler options under config.reconciler, not in config.extraToml" }}
{{- end }}

[reconciler]
{{- range $reconcilerSet }}
{{ . }}
{{- end }}
{{- if $ignoreMissingLimit }}
startup_ignore_missing_limit = true
{{- end }}
{{- end }}

{{- $threading := $root.Values.config.threading }}
{{- if and $threading $threading.pinCpus }}

[threading]
pin_cpus = true
{{- end }}

[topology]
type = "kubernetes"
shard_count = {{ $shardCount | int }}
{{- if hasKey $root.Values.config "numSlotGroups" }}
num_slot_groups = {{ $root.Values.config.numSlotGroups | int }}
{{- end }}

[topology.kubernetes]
namespace = {{ $root.Release.Namespace | quote }}
default_port = 6379
cluster_domain = {{ default "cluster.local" $root.Values.config.clusterDomain | quote }}
{{- with $root.Values.config.preferredEndpointType }}
{{- if not (has . (list "ip" "hostname")) }}
{{- fail (printf "config.preferredEndpointType must be \"ip\" or \"hostname\", got %v" .) }}
{{- end }}
preferred_endpoint_type = {{ . | quote }}
{{- end }}
{{- with $root.Values.config.ipFamily }}
{{- if not (has . (list "ipv4" "ipv6")) }}
{{- fail (printf "config.ipFamily must be \"ipv4\" or \"ipv6\", got %v" .) }}
{{- end }}
{{- if and (eq . "ipv6") (ne ($root.Values.config.preferredEndpointType | default "ip") "hostname") (or (not (hasPrefix "[" ($server.bind | default ""))) (hasPrefix "[::1]" ($server.bind | default ""))) }}
{{- fail "config.ipFamily ipv6 advertises pod IPv6 addresses, so config.server.bind must listen on IPv6, e.g. \"[::]:6379\"" }}
{{- end }}
ip_family = {{ . | quote }}
{{- end }}

[topology.kubernetes.shards]
{{- range $j, $_ := until $shardCount }}
{{ $j }} = { service = {{ printf "%s-shard-%d" $fullname $j | quote }} }
{{- end }}

{{- /*
Always emit a `shard` tag so per-shard breakdowns work even without
DogStatsD origin detection. The shard index is known at chart render
time because each shard gets its own ConfigMap.
*/}}

[metrics.global_tags]
shard = {{ .shardIndex | quote }}
{{- $globalTags := $root.Values.config.metrics.globalTags }}
{{- range $k, $v := $globalTags }}
{{ $k }} = {{ $v | quote }}
{{- end }}

{{- $dogstatsd := $root.Values.config.metrics.dogstatsd }}
{{- if $dogstatsd.enabled }}

[metrics.dogstatsd]
address = "${DD_AGENT_HOST}:{{ $dogstatsd.port | default 8125 }}"
{{- if $dogstatsd.prefix }}
prefix = {{ $dogstatsd.prefix | quote }}
{{- end }}
{{- end }}

{{- if $root.Values.config.extraToml }}
{{ $root.Values.config.extraToml }}
{{- end }}
{{- end }}
