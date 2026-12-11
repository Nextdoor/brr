{{/*
Prevent accidental shard count changes on upgrade.

Changing the shard count after initial deployment is fundamentally unsafe:
slot ownership is derived from shard_count, so changing it silently
redistributes data and can cause loss or corruption.

On first install a ConfigMap records the shard count. On every subsequent
upgrade, `lookup` reads it back and compares to .Values.shards. If they
differ, the template fails unless the operator explicitly opts in.

`lookup` returns an empty dict during `helm template` (no cluster access),
so this check only fires on real install/upgrade operations.

To override (e.g., during a planned re-shard migration):
  helm upgrade ... --set dangerouslyAllowShardCountChange=true
The ConfigMap then updates to the new count.
*/}}
{{- define "brr.validateShardCount" -}}
{{- $fullname := include "brr.fullname" . }}
{{- $requestedShards := int .Values.shards }}
{{- $cmName := printf "%s-shard-lock" $fullname }}
{{- $existing := lookup "v1" "ConfigMap" .Release.Namespace $cmName }}
{{- if and $existing $existing.data }}
  {{- $installedShards := int (index $existing.data "shardCount") }}
  {{- if ne $installedShards $requestedShards }}
    {{- if not .Values.dangerouslyAllowShardCountChange }}
      {{- fail (printf "Refusing to change shard count from %d to %d. Each pod derives its slot ownership from shard_count — during a rolling update, old pods (shard_count=%d) and new pods (shard_count=%d) will disagree on which shard owns which slots, serving stale or incorrect data for any key whose ownership shifted. Set dangerouslyAllowShardCountChange=true only after taking the cluster offline or with a coordinated migration plan." $installedShards $requestedShards $installedShards $requestedShards) }}
    {{- end }}
  {{- end }}
{{- end }}
{{- end }}
