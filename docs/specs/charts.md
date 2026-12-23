# Helm Charts

Defines the layered Helm chart layout that ships brr — what each chart is for,
what it can and cannot assume about its environment, and where
deployment-specific configuration is allowed to live.

## Purpose

Charts under `charts/` fall into three layers, each with a distinct audience
and a distinct set of allowed assumptions. The split keeps the redistributable
artifact clean of deployment-only configuration while still letting an
operator deploy brr as plain Helm releases. Conflating the layers — putting
deployment-specific values in the base chart, or operator tooling in the
open-source artifact — is the failure mode this spec exists to prevent.

## Responsibilities

- Define the contract each chart upholds with its consumers
- Define what each chart may and may not depend on
- Define the relationships between charts (subchart vs sibling, who renders
  what)
- Provide a decision rule for "which chart does this configuration belong in?"

## Chart Layout

### `charts/brr` — Base chart

The canonical, redistributable Helm chart for deploying brr on Kubernetes. This
is the published artifact; everything in it must be safe to release under
brr's open-source license and useful to any operator.

**Audience.** Operators standing up brr on their own Kubernetes cluster, plus
deployment wrapper charts that consume `charts/brr` as a subchart.

**Contract.**

- Reasonable production defaults — sizing, probes, anti-affinity, PDBs, and
  resource requests that an operator can adopt without re-deriving them.
  Patterns should follow conventions established by well-regarded OSS charts
  (Bitnami, Prometheus community, Strimzi) so the chart is familiar on first
  read.
- Installable from the registry with no image values: the default image is
  the brr image of the chart's own release.
- Batteries-included for the brr workload itself: StatefulSets, headless and
  client Services, ConfigMaps, optional NodePort exposure.
- No observability vendor resources. Dashboards and monitors that describe
  the workload belong to the deployment layer, so the base chart never
  checks for a vendor CRD and renders nothing that pages anyone. What such
  resources need from it is part of its contract: the metric names and
  tags in [Metrics](./metrics.md), and the `<fullname>-shard-<i>`
  StatefulSet naming every pod-scoped query keys on.
- Zero references to any one operator's internal systems. No proprietary IAM
  CRDs, no Crossplane compositions, no internal access-control templates, no
  Datadog API keys, no internal namespace conventions, no internal registry
  paths, no internal cluster-domain assumptions, no IRSA role ARNs.
- All operator-specific knobs (custom nodeSelector keys, autoscaler taints,
  service-mesh proxy opt-outs, internal annotation keys) are expressible via
  `values.yaml`-driven extension points (`nodeSelector`, `tolerations`,
  `podAnnotations`, `extraEnv`, `affinity`, `topologySpreadConstraints`),
  never baked into the template.
- `[metrics.global_tags]` carries only the `shard` tag, which is rendered per
  ConfigMap and not expressible through the user-facing `globalTags` map.
  Every other tag goes through `config.metrics.globalTags`.
- A config change restarts pods through a checksum annotation on the pod
  template, except `config.reconciler.startupIgnoreMissingLimit`: that
  emergency override is left out of the checksum, so flipping it during a
  stuck rollout updates the ConfigMap without restarting healthy pods.

**What it must not assume.**

- That the IAM role exists, or that it's managed by Crossplane / IRSA / a
  particular controller. Authentication is handled through pluggable values
  (`aws.existingSecret`, `aws.accessKeyId`, or a pre-existing IRSA-annotated
  ServiceAccount).
- That a Datadog agent is reachable. DogStatsD must be opt-in.
- That a specific Kubernetes cluster domain is in use. `clusterDomain`
  defaults to `cluster.local` and is overridable.
- That clients can reach pods by IP. brr advertises pod IPs by default
  (`preferredEndpointType: ip`); deployments that match on names, such as TLS
  SAN checks or Istio egress allowlists, set `preferredEndpointType: hostname`.
- With `ipFamily: ipv6`, that `config.server.bind` is the IPv6 wildcard, `[::]`: rendering
  fails otherwise, since clients would be sent to an address nothing listens
  on. The headless Services then use
  `ipFamilyPolicy: PreferDualStack`, so peers' IPv6 addresses are published on
  IPv4-primary dual-stack clusters.
- That a specific instance family is available. The defaults are illustrative
  and overridable; instance pinning lives in the consumer chart.

### Deployment wrapper charts

A wrapper chart installs brr as one specific cluster: one chart, one cluster
identity, plus whatever environment overlays the operator needs. Wrapper
charts live in each operator's own deployment repository, never in this one.
This section describes the recommended pattern; each operator documents its
own conventions in its deployment repository.

**Audience.** Platform engineers deploying or operating a particular brr
cluster.

**Contract.**

- Depends on `charts/brr` as a subchart, pinned by version from
  `oci://ghcr.io/<owner>/charts`. Every brr-workload value
  flows down to that subchart through the `brr:` key in `values.yaml`;
  nothing about pod topology or the server config is re-templated here.
- Observability resources that describe this cluster, such as dashboards and
  monitors, are installed by the wrapper, from its own templates or from a
  sibling chart the wrappers share, and are keyed on the same fullname the
  wrapper gives the `brr` subchart. They never come from `charts/brr`.
- Resources specific to the operator's environment live in the wrapper's own
  templates: IAM resources, network policies, access-control resources, and
  similar.
- If something other than the brr subchart owns the ServiceAccount (for
  example a controller that creates and IRSA-annotates it), the subchart's
  own ServiceAccount must stay off (`serviceAccount.create: false`). Two
  owners of one ServiceAccount wedge upgrades when one of them deletes it.
- The cluster's identity lives in the wrapper: metric tags such as
  `brr_cluster_name`, the ServiceAccount name, the S3 bucket, node selectors,
  tolerations, and any mesh or platform annotations.

**What it must not contain.**

- Anything that would be useful to an external operator and isn't already
  expressible through `charts/brr` values. If a generally-useful pattern
  shows up here, it belongs upstream in the base chart with sensible
  defaults.
- A second cluster's identity. One chart deployment is one cluster; a new
  cluster gets its own wrapper chart.

### `charts/benchmark` — Benchmarking environment

The environment for running BRR vs Valkey (and optionally Kvrocks) comparison
benchmarks inside a Kubernetes cluster.

**Audience.** Engineers running side-by-side performance comparisons, plus CI
workflows that exercise BRR-only bottleneck-hunting and regression tracking.

**Contract.**

- Depends on `charts/brr` (subchart) for a single-shard, single-replica brr
  cluster and on the upstream `minio` chart for the manifest backend when
  the test environment doesn't have S3 access.
- Provisions a parallel Valkey StatefulSet and a benchmarking pod running
  `memtier_benchmark`. With `azAffinity.enabled`, Valkey, Kvrocks and the
  setup Job follow the benchmark pod's zone, Valkey stays off brr's node and
  Kvrocks stays off both; it is off by default.
- Provisions a Kvrocks StatefulSet when `kvrocks.enabled` is set (off by
  default). Kvrocks has no direct I/O mode, so it is measured in memory only.
- Provisions a setup Job that generates synthetic test data, uploads it to
  the bundled MinIO, and primes Valkey with the same dataset so the
  systems serve identical traffic.
- Leaves Kvrocks fully compacted and cached: the setup Job fails unless every
  SST is in the last level, the key count matches the load, and a full read
  of the key range causes no block cache misses.
- Does not place pods by default: nothing keeps them in one availability
  zone or on separate hosts. Placement is the operator's job, through
  `brr.nodeSelector`/`brr.tolerations`/`brr.affinity` for brr,
  `minio.nodeSelector`/`minio.affinity` for MinIO, `nodeSelector` and
  `tolerations` on `valkey`, `kvrocks`, `benchmarkPod` and `setupJob`, and the
  opt-in `azAffinity` above (see `charts/benchmark/README.md`).

**What it must not assume.**

- That it is the canonical brr deployment. This chart exists for benchmarking
  only; it intentionally drops production patterns (multi-shard topology,
  replicas-per-shard, PDB) that would dilute the measurement.

## Decision Rule

"Which chart does this configuration belong in?"

1. If it would be useful to any brr operator and contains no
   operator-specific references → `charts/brr`.
2. If it is a vendor observability resource describing the workload — a
   dashboard, a monitor — → the deployment layer: a wrapper chart's own
   templates, or a sibling chart the wrappers share. Never `charts/brr`.
3. If it is specific to one cluster's identity, IAM, networking, or operator
   tooling → that cluster's wrapper chart.
4. If it exists only to compare brr against another system or to hunt
   regressions → `charts/benchmark`.

A pattern that starts in (3) or (4) and turns out to generalize should be
hoisted into `charts/brr` with sensible defaults; this is the supported
direction of code movement. The reverse — pushing operator specifics down
into the base chart — is not. Rule (2) is the one exception: a dashboard or
monitor generalizes into the deployment layer's shared chart, not into
`charts/brr`.

## Tradeoffs and Constraints

- The base chart accepts a richer values surface than the wrapper charts
  strictly need. This is the price of being redistributable: every
  operator-specific behavior in a wrapper chart must be expressible as an
  override the base chart already understands.
- The base chart is published only by a brr release, as an OCI artifact at
  `oci://ghcr.io/<owner>/charts/brr`, with its chart version and appVersion
  both set to the release's version (tag `v1.2.3` publishes `1.2.3`). The
  version in `charts/brr/Chart.yaml` is a placeholder and is never
  published as-is. Merges to main publish no chart, so a base-chart change
  reaches a deployment only through a release.
- The chart's default image is `ghcr.io/nextdoor/brr` at the chart's
  appVersion (a fork publishing its own chart overrides `image.repository`), so chart and image move together: a deployment that pins the
  chart version runs the image of the same release, and a release whose
  image needs a new chart value ships both in one step. A deployment may
  still override `image.tag` to run a different build, at the risk of a
  chart/image mismatch.
- A brr release moves no git refs and changes no files in this repository.
  Each deployment repository pins the chart version it runs and rolls a
  release out by bumping that pin.
- A sibling chart that describes the workload cannot see `charts/brr`'s
  values, so whatever it needs from the workload — at minimum the cluster
  fullname — is repeated in the wrapper rather than derived. Helm gives
  sibling subcharts no way to read each other's values short of `global`,
  and the base chart reading `global` would make its standalone install
  depend on a wrapper-chart convention. A few repeated values are the price
  of the base chart carrying no vendor resources.

## Behavioral Scenarios

| Scenario | Expected behavior |
|----------|-------------------|
| A new brr feature is added that needs a chart-side knob | The knob is added to `charts/brr/values.yaml` with a sensible default and documented inline; wrapper charts override only if they diverge |
| An operator introduces a new internal annotation key brr pods must carry | The annotation is added to the wrapper chart's `podAnnotations`; the base chart already understands `podAnnotations` |
| A new brr cluster is needed with its own identity | A new wrapper chart is created in the operator's deployment repository; the base chart is not modified |
| A brr release is published | Images are pushed, then `charts/brr` is pushed at the release's version; nothing under `charts/` changes in git. Deployments roll out by bumping their pinned chart version |
| A change to `charts/brr` merges to main | No chart is published; the change ships with the next release |
| A wrapper chart or deployment-specific values are proposed for this repository | Wrong repository: they belong in the operator's deployment repository |
| The base chart needs an operator-only resource (an IAM custom resource, an internal CRD) | Wrong layer — that resource belongs in a wrapper chart's own `templates/`, not in `charts/brr` |
| The benchmark needs a production-shaped brr cluster | Wrong chart — production-shape testing uses a wrapper chart in a deployment repository, not `charts/benchmark` |
| An external operator wants to deploy brr without DogStatsD | `charts/brr` defaults DogStatsD off; nothing else needs to change |
| An external operator wants their own IAM strategy | They set `aws.existingSecret` or pre-create an IRSA-annotated ServiceAccount; the base chart never assumes the controller managing it |
| An operator wants brr without any vendor dashboards or monitors | They install `charts/brr` alone; it renders no observability vendor resources |
| A dashboard or monitor for brr is proposed for `charts/brr` | Wrong layer — it belongs in the deployment layer, keyed on the chart's fullname and metric contract |

## Related Documentation

- [Deployment](../operations/deployment.md)
- [Kubernetes Quickstart](../getting-started/kubernetes.md)
- [Metrics](./metrics.md)
- [HttpStatusServer](./http-status-server.md)
- `charts/brr/values.yaml`
- `charts/benchmark/values.yaml`
