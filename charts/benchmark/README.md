# benchmark

BRR vs Valkey benchmark environment, with optional Kvrocks.

This chart remains the canonical environment for side-by-side BRR vs Valkey
comparison. The local scripts and CI workflow focus on BRR-only bottleneck
hunting and regression tracking.

This chart deploys:
- A single-shard, single-replica BRR cluster
- A standalone Valkey instance
- A standalone Kvrocks instance (`kvrocks.enabled`, off by default; see [Kvrocks](#kvrocks))
- A benchmark pod with memtier_benchmark (`benchmarkPod.enabled`)
- A setup Job that generates test data, uploads to S3, and loads into
  Valkey and Kvrocks
- MinIO as a self-contained S3 backend (`minio.enabled`, on by default)

The published results use i8g.2xlarge nodes for BRR, Valkey and Kvrocks and a
c8g node for the benchmark pod, all in one availability zone. The
chart does not enforce that layout; see [Node placement](#node-placement).

The setup Job stages three BRR datasets under `s3://<bucket>/data/<keyspace>/`:
- `v1`: uncompressed baseline, loaded into Valkey and Kvrocks and published as `latest`
- `v2`: LZ4 dictionary-compressed dataset for version-swap testing
- `v3`: uncompressed no-bloom dataset with 4 KiB data blocks

## Prerequisites

1. Make sure the tools image (`brr-tools`) is available. The setup Job runs
   `brr-testgen` and `brr-valkey-loader` from it. CI publishes it alongside
   the server image, or build it yourself:

   ```bash
   docker build --target tools -t <registry>/brr-tools:latest .
   docker push <registry>/brr-tools:latest
   ```

2. The chart serves data from the bundled MinIO (`minio.enabled`). The setup
   Job and benchmark pod always talk to it, so an external S3 bucket is not
   supported; keep MinIO enabled.

3. Create the namespace you want to deploy into.

## Deploy

```bash
helm repo add minio https://charts.min.io/
helm dependency update charts/benchmark
helm upgrade --install benchmark charts/benchmark \
  --namespace <namespace> \
  --values charts/benchmark/values.yaml \
  --values <your-overlay>.yaml
```

`values.yaml` holds environment-neutral defaults. Your overlay must at least
set the images (`brr.image`, `setupJob.image.repository`, and
`benchmarkPod.image.repository` with `benchmarkPod.enabled: true`; the setup
Job and benchmark pod both need the tools image, since the server image is
distroless and carries no shell, `memtier_benchmark` or `valkey-cli`), plus node
placement and anything else specific to your cluster. `values.yaml` already
points BRR at the bundled MinIO (endpoint, credentials, `manifestPath`).
`values.ci.yaml` is the overlay CI uses on a local Kind cluster; use it as a
reference, but don't copy its images: they are local `:test` builds with
`pullPolicy: Never`.

## Node placement

The chart does not place pods for you. Out of the box it neither puts BRR,
Valkey, Kvrocks, and the benchmark pod in the same availability zone nor keeps
them on separate hosts, so the scheduler may co-locate them on one node or spread
them across zones. Either one skews results: shared nodes contend for CPU,
memory bandwidth, and NVMe, and cross-zone hops add network latency to every
request. Align zones and split hosts yourself for your environment.

The chart gives you these controls:

- `brr.nodeSelector`, `brr.tolerations`, `brr.affinity` (passed to `charts/brr`)
- `valkey.nodeSelector`, `valkey.tolerations`
- `kvrocks.nodeSelector`, `kvrocks.tolerations`
- `benchmarkPod.nodeSelector`, `benchmarkPod.tolerations`
- `setupJob.nodeSelector`, `setupJob.tolerations`
- `azAffinity.enabled`: requires Valkey, Kvrocks and the setup Job to run in
  the benchmark pod's zone, keeps Valkey off BRR's node, and keeps Kvrocks off
  both

MinIO only serves the setup upload and BRR's initial download, not the
measured reads, so it can run anywhere.

### Example: Karpenter on EKS

A dedicated NodePool restricted to one zone handles zone alignment, and
per-pod instance-type selectors plus `azAffinity` keep the workloads on
separate hosts. Adjust the zone, instance types, and `EC2NodeClass` to
your cluster.

```yaml
apiVersion: karpenter.sh/v1
kind: NodePool
metadata:
  name: brr-benchmark
spec:
  template:
    spec:
      nodeClassRef:
        group: karpenter.k8s.aws
        kind: EC2NodeClass
        name: default  # use instanceStorePolicy: RAID0 so emptyDir lands on local NVMe
      requirements:
        - key: topology.kubernetes.io/zone
          operator: In
          values: ["us-west-2a"]
        - key: node.kubernetes.io/instance-type
          operator: In
          values: ["i8g.2xlarge", "c8g.2xlarge"]
      taints:
        - key: brr-benchmark
          effect: NoSchedule
  disruption:
    consolidationPolicy: WhenEmpty
    consolidateAfter: 10m
```

```yaml
# Overlay for the chart
azAffinity:
  enabled: true  # Valkey and setup Job follow the benchmark pod; Valkey avoids BRR's node

brr:
  nodeSelector:
    karpenter.sh/nodepool: brr-benchmark
    node.kubernetes.io/instance-type: i8g.2xlarge
  tolerations:
    - {key: brr-benchmark, operator: Exists, effect: NoSchedule}

valkey:
  nodeSelector:
    karpenter.sh/nodepool: brr-benchmark
    node.kubernetes.io/instance-type: i8g.2xlarge
  tolerations:
    - {key: brr-benchmark, operator: Exists, effect: NoSchedule}

benchmarkPod:
  enabled: true
  nodeSelector:
    karpenter.sh/nodepool: brr-benchmark
    node.kubernetes.io/instance-type: c8g.2xlarge
  tolerations:
    - {key: brr-benchmark, operator: Exists, effect: NoSchedule}

setupJob:
  nodeSelector:
    karpenter.sh/nodepool: brr-benchmark
  tolerations:
    - {key: brr-benchmark, operator: Exists, effect: NoSchedule}
```

## Running Benchmarks

```bash
kubectl exec -it -n <namespace> deploy/benchmark-bench -- /bin/bash

# Rotate BRR through staged datasets, or select one explicitly.
swap-version
swap-version v3

# BRR benchmark (read-only, 100s)
memtier_benchmark -s $BRR_HOST -p $BRR_PORT \
  --key-prefix="$KEY_PREFIX" --key-minimum=$KEY_MIN --key-maximum=$KEY_MAX \
  --key-pattern=R:R --ratio=0:1 \
  -t 4 -c 4 --pipeline=10 \
  --test-time 100 --hide-histogram

# Valkey benchmark (read-only, 100s)
memtier_benchmark -s $VALKEY_HOST -p $VALKEY_PORT \
  --key-prefix="$KEY_PREFIX" --key-minimum=$KEY_MIN --key-maximum=$KEY_MAX \
  --key-pattern=R:R --ratio=0:1 \
  -t 4 -c 4 --pipeline=10 \
  --test-time 100 --hide-histogram

# Kvrocks benchmark (read-only, 100s)
memtier_benchmark -s $KVROCKS_HOST -p $KVROCKS_PORT \
  --key-prefix="$KEY_PREFIX" --key-minimum=$KEY_MIN --key-maximum=$KEY_MAX \
  --key-pattern=R:R --ratio=0:1 \
  -t 4 -c 4 --pipeline=10 \
  --test-time 100 --hide-histogram
```

## Kvrocks

Set `kvrocks.enabled: true` to add [Apache Kvrocks](https://kvrocks.apache.org/).
It has no direct I/O mode, so the chart only benchmarks it in memory. After
loading the `v1` dataset, the setup Job brings it to its best read state:

1. Runs `COMPACT`, waits for it to finish, and checks that every SST is in the
   last level and that the key count matches what was loaded.
2. Reads the benchmarked key range until a pass has no block cache misses,
   checking that the reads find keys.

The Job fails if either check fails. If the warm-up fails, raise
`rocksdb.block_cache_size` (in MB), and the memory limit with it. With 1 KB
values, allow about 1.4 KB of cache per key.

`kvrocks.config` maps `kvrocks.conf` settings to values, and overlays merge into
it key by key. The defaults suit a small test dataset, and the chart sets no
resources. For 12.5M keys with 1 KB values on an i8g.2xlarge, use:

```yaml
kvrocks:
  enabled: true
  config:
    workers: "6"  # one per vCPU
    rocksdb.block_cache_size: "32768"
  # Guaranteed QoS. Give Valkey the same, so the servers are comparable.
  resources:
    requests: {cpu: "6", memory: 48Gi}
    limits: {cpu: "6", memory: 48Gi}
```

The cache is lost if the Kvrocks pod restarts (check its restart count after a
run), and the data too if the pod is rescheduled. Delete the setup Job and run
`helm upgrade` again to redo the setup before measuring.

## Configuration

Key values to override:

| Value | Default | Description |
|-------|---------|-------------|
| `kvrocks.enabled` | false | Deploy Kvrocks and load the `v1` dataset into it |
| `kvrocks.config` | see `values.yaml` | `kvrocks.conf` settings, merged key by key |
| `setupJob.numKeys` | 1000 | Total number of keys to generate |
| `setupJob.valueFormat` | ycsb | Value format (ycsb or random-bytes) |
| `setupJob.keyspace` | bench | Keyspace name |
| `setupJob.blockAlign` | false | Pad SST data blocks to block-size boundaries (one device page per random block read). Applies to the uncompressed v1/v3 datasets; v2 (lz4+dict) is never aligned |
| `setupJob.s3Bucket` | brr-benchmark | S3 bucket used for canonical paths: `s3://<bucket>/data/...` and `s3://<bucket>/latest/...` |

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│          Same Availability Zone (see Node placement)         │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────┐  │
│  │  BRR          │  │  Valkey       │  │  Benchmark Pod   │  │
│  │  i8g.2xlarge  │  │  i8g.2xlarge  │  │  c8g.2xlarge    │  │
│  │  (NVMe+S3)   │  │  (in-memory)  │  │  (memtier)       │  │
│  └──────────────┘  └──────────────┘  └──────────────────┘  │
│       node A            node B             node C            │
└─────────────────────────────────────────────────────────────┘
```
