# Deployment

## Instance selection

brr serves data directly from NVMe-backed SST files. **Fast local NVMe storage is critical for performance** — network-attached volumes (EBS, EFS) add latency that defeats the purpose of a low-latency serving layer.

Recommended AWS instance families:

| Instance | vCPUs | Memory | NVMe Storage | Use case |
|---|---|---|---|---|
| **i8g.xlarge** | 4 | 32 GB | 1× 750 GB | Small-to-medium datasets |
| **i8g.2xlarge** | 8 | 64 GB | 1× 1.5 TB | Large datasets, higher QPS |
| **i8g.4xlarge** | 16 | 128 GB | 1× 3.0 TB | Very large datasets |

The `i8g` family provides the best balance of NVMe throughput, memory (for page cache), and cost for brr workloads. Memory acts as a read cache — the more hot data fits in the page cache, the fewer disk reads and the lower your tail latency.

::: tip
Size your instances so the hot portion of your dataset fits in memory. brr works with any dataset size up to the NVMe capacity, but cache-hit reads (sub-microsecond) are significantly faster than disk reads (~50-100μs on NVMe).
:::

## Kubernetes

Brr ships a Helm chart (`charts/brr/`, published as `oci://ghcr.io/nextdoor/charts/brr`) that provisions StatefulSets, headless Services, and a cluster entry-point Service. The chart is the recommended way to deploy brr on Kubernetes.

### Helm Quick Start

```bash
BRR_VERSION=1.2.3  # a published release, without the leading "v"
helm install brr oci://ghcr.io/nextdoor/charts/brr --version "$BRR_VERSION" \
  --set config.storage.manifestPath=s3://my-bucket/brr/manifests/ \
  --set aws.region=us-east-1 \
  --set shards=3 \
  --set replicas=2
```

Each brr release publishes the chart at the release's version (release
`v1.2.3` is chart version `1.2.3`), and the chart runs the
`ghcr.io/nextdoor/brr` image of that same release unless `image.repository`
or `image.tag` override it. Installing from a checkout (`./charts/brr`)
works too, but set `image.tag` to a published image, since the in-repo
chart's version is a placeholder.

This creates:

- **3 StatefulSets** (`brr-shard-0`, `brr-shard-1`, `brr-shard-2`), each with 2 pods (1 primary + 1 replica) — 6 pods total
- **3 headless Services** (`brr-shard-0`, `brr-shard-1`, `brr-shard-2`) — one per shard, providing DNS for individual pods (used by the TopologyManager for EndpointSlice discovery)
- **1 client Service** (`brr`) — a ClusterIP service that routes to any pod across all shards, serving as the cluster entry point (equivalent to an ElastiCache configuration endpoint)

Connect with `redis-cli`:

```bash
kubectl run redis-cli --rm -it --image redis:7 -- \
  redis-cli -h brr.<namespace>.svc -c
```

The `-c` flag makes `redis-cli` follow `MOVED` redirects from the entry-point
service. Cluster client libraries typically discover topology using `CLUSTER
SLOTS` or `CLUSTER SHARDS` and route requests directly to shard endpoints.

### Architecture

Brr uses a shared-nothing architecture. Each shard is a StatefulSet that independently polls manifests, downloads SST files, and serves traffic. Shards have no communication with each other — each one manages its own storage and data lifecycle. Replicas within a shard serve identical data loaded from the same manifest.

```
Namespace: brr
├── Service: brr (ClusterIP — cluster entry point, routes to ANY pod)
├── StatefulSet: brr-shard-0 (replicas: 2)
│   ├── Pod: brr-shard-0-0  (primary)
│   └── Pod: brr-shard-0-1  (replica)
├── StatefulSet: brr-shard-1 (replicas: 2)
│   ├── Pod: brr-shard-1-0  (primary)
│   └── Pod: brr-shard-1-1  (replica)
├── Service: brr-shard-0 (headless, ClusterIP: None — per-pod DNS)
└── Service: brr-shard-1 (headless, ClusterIP: None — per-pod DNS)
```

**Service architecture:**

- The **client service** (`brr`) is the single entry point for Valkey clients. It selects all brr pods across all shards. Clients connect here, issue `CLUSTER SLOTS`, and then route subsequent commands directly to the correct pod, by pod IP (the default) or, with `config.preferredEndpointType: hostname`, by its headless-service DNS name.
- The **headless services** (`brr-shard-N`) provide stable DNS for each pod within a shard's StatefulSet. The TopologyManager watches their EndpointSlices to discover pod addresses and reports them in `CLUSTER SLOTS` / `CLUSTER NODES` responses.
- The generated topology config uses explicit numeric shard IDs under `[topology.kubernetes.shards]`, each referencing its headless Service.
- Optional **NodePort services** (`shardNodePort.enabled: true`) expose each shard externally for local development (e.g., Kind clusters). Each shard gets a unique NodePort starting from `shardNodePort.basePort` (default 30379).

### Topology Discovery

In Kubernetes, each shard is deployed as a StatefulSet with a headless Service. Rather than hardcoding node addresses, the TopologyManager watches EndpointSlices to discover pod addresses dynamically.

```mermaid

flowchart TB
    Client["Client Service<br/>(ClusterIP)<br/>config endpoint"]
    Discover["CLUSTER SLOTS<br/>discover topology"]

    Client --> Discover

    Discover --> Slot0
    Discover --> Slot1
    Discover --> Slot2

    Slot0["Shard 0 slot ranges (Maglev)"]
    Slot1["Shard 1 slot ranges (Maglev)"]
    Slot2["Shard 2 slot ranges (Maglev)"]

    subgraph Shard0["Shard 0"]
        direction TB

        subgraph SS0["StatefulSet"]
            direction TB
            S0P0["pod-0<br/>(primary)"]
            S0P1["pod-1<br/>(replica)"]
            S0P0 --> S0P1
        end

        S0Svc["Headless Service"]
        S0P0 --> S0Svc
        S0P1 --> S0Svc

        S0EP0["EndpointSlice<br/>pod-0 endpoint"]
        S0EP1["EndpointSlice<br/>pod-1 endpoint"]
        S0Svc --> S0EP0
        S0Svc --> S0EP1
    end

    subgraph Shard1["Shard 1"]
        direction TB

        subgraph SS1["StatefulSet"]
            direction TB
            S1P0["pod-0<br/>(primary)"]
            S1P1["pod-1<br/>(replica)"]
            S1P0 --> S1P1
        end

        S1Svc["Headless Service"]
        S1P0 --> S1Svc
        S1P1 --> S1Svc

        S1EP0["EndpointSlice<br/>pod-0 endpoint"]
        S1EP1["EndpointSlice<br/>pod-1 endpoint"]
        S1Svc --> S1EP0
        S1Svc --> S1EP1
    end

    subgraph Shard2["Shard 2"]
        direction TB

        subgraph SS2["StatefulSet"]
            direction TB
            S2P0["pod-0<br/>(primary)"]
            S2P1["pod-1<br/>(replica)"]
            S2P0 --> S2P1
        end

        S2Svc["Headless Service"]
        S2P0 --> S2Svc
        S2P1 --> S2Svc

        S2EP0["EndpointSlice<br/>pod-0 endpoint"]
        S2EP1["EndpointSlice<br/>pod-1 endpoint"]
        S2Svc --> S2EP0
        S2Svc --> S2EP1
    end

    Slot0 --> Shard0
    Slot1 --> Shard1
    Slot2 --> Shard2

    classDef plain fill:#ffffff,stroke:#6b7280,stroke-width:1.5px,color:#111827
    classDef accent fill:#eff6ff,stroke:#93c5fd,stroke-width:1.5px,color:#111827
    classDef slot fill:#f9fafb,stroke:#9ca3af,stroke-width:1px,color:#374151
    classDef svc fill:#f3f4f6,stroke:#9ca3af,stroke-width:1.5px,color:#111827
    classDef endpoint fill:#f8fafc,stroke:#cbd5e1,stroke-width:1px,color:#334155

    class Client,Shard0,Shard1,Shard2,SS0,SS1,SS2,S0P0,S0P1,S1P0,S1P1,S2P0,S2P1 plain
    class Discover accent
    class Slot0,Slot1,Slot2 slot
    class S0Svc,S1Svc,S2Svc svc
    class S0EP0,S0EP1,S1EP0,S1EP1,S2EP0,S2EP1 endpoint

```

**How discovery works:**

- Slot-group ownership is defined from config and `num_slot_groups`; only node addresses are discovered
- Each configured headless Service corresponds to exactly one explicit shard ID
- That shard ordinal owns a set of slot groups in the runtime topology, assigned by Maglev hashing (generally several non-contiguous slot ranges)
- The headless Service per shard maps to all pods in that shard's StatefulSet
- Kubernetes discovery requires hostname-bearing StatefulSet endpoints so node identity remains stable across pod restarts
- EndpointSlice watch discovers all pods in the StatefulSet and records their readiness separately
- If one or more pods are ready, the first ready ordinal is treated as the primary and the remaining discovered pods are replicas
- If no pods are ready, the lowest ordinal remains the failed primary until a ready pod appears again

For example, with `num_slot_groups = 64` and two configured shard Services:

- Each shard owns 32 slot groups assigned by Maglev, generally in non-contiguous ranges
- Use `CLUSTER SLOTS` or `CLUSTER SHARDS` to inspect the actual slot ranges

**Replica discovery:** When a shard's StatefulSet has `replicas: 3`, Kubernetes creates pods `brr-shard0-0`, `brr-shard0-1`, `brr-shard0-2`. The EndpointSlice for the headless Service lists all three with hostnames and readiness. The TopologyManager sorts by pod name, elects the first ready ordinal as primary, and reports the remaining discovered pods as replicas. If ordinal 0 becomes not ready while ordinal 1 is ready, ordinal 1 becomes primary so `CLUSTER` metadata and `MOVED` both point at the same node. If every pod for a previously known shard disappears, brr retains the last known node identities and marks them failed instead of inventing a replacement address.

See [TopologyManager spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/topology-manager.md) for the full behavioral contract and known limitations.

### Probes

The startup probe is the most important probe configuration. Brr blocks on initial reconciliation — downloading all SST files and opening their immutable SST snapshots — before it begins serving. For large datasets (tens of GBs), this can take several minutes depending on network bandwidth and disk speed. Configure a generous `failureThreshold` to accommodate this.

```yaml
startupProbe:
  httpGet:
    path: /startup
    port: 8080
  periodSeconds: 5
  failureThreshold: 120  # Allow up to 10 min for initial data download
livenessProbe:
  httpGet:
    path: /health
    port: 8080
  periodSeconds: 10
readinessProbe:
  httpGet:
    path: /startup
    port: 8080
  periodSeconds: 1
  failureThreshold: 1
```

Keep readiness probing frequent: on shutdown brr flips `/startup` to `503`
before it stops accepting client connections, and the propagation delay should
cover Kubernetes endpoint removal plus client cluster-state refresh.

**Startup time expectations:**
- Small datasets (< 1 GB): seconds
- Medium datasets (1-10 GB): 1-3 minutes
- Large datasets (10-50 GB): 3-10 minutes depending on S3 throughput and disk speed

### RBAC

Kubernetes topology discovery requires EndpointSlice access:

```yaml
rules:
- apiGroups: ["discovery.k8s.io"]
  resources: ["endpointslices"]
  verbs: ["get", "list", "watch"]
```

### Debugging a Live Pod

The server image (`brr`) is distroless: it holds the brr binaries, glibc and
CA certificates, with no shell or debugging tools, so `kubectl exec` into the
brr container cannot open a shell. Attach the tools image (`brr-tools`) as an
ephemeral container instead. It ships `perf`, `gdb`, `strace`, `valkey-cli`,
`ldb`/`sst_dump`, `vmtouch`, `memtier_benchmark` and the AWS CLI:

```bash
kubectl debug -it <pod> --target=brr --profile=sysadmin \
  --image=ghcr.io/nextdoor/brr-tools:<tag> -- bash
```

`--target=brr` shares the brr container's PID namespace, so brr is visible
(as PID 1 under the chart's defaults) and `perf`/`gdb` resolve its symbols
through `/proc/<pid>/root`. `--profile=sysadmin` runs the debug container as
root; drop it for tools that need no privileges, such as `valkey-cli`.

### Scaling

- **Adding replicas**: Increase the StatefulSet's `replicas` count. TopologyManager discovers new pods automatically. The new pod downloads data from S3, joins topology, and begins serving. Existing pods are unaffected — no data movement occurs.
- **Adding shards**: Requires launching a new cluster with the updated shard count and cutting clients over to it. Because producer output is keyed by slot group (not shard), no SST rewrite is needed as long as `num_slot_groups` stays fixed and the new shard count does not exceed it. See [Clustering — Scaling Operations](/concepts/clustering#scaling-operations) for the conceptual model.

## Static Configuration

When a `topology` section is present in the config file, the TopologyManager parses it into the internal `Topology` representation. Static shard entries are keyed by explicit shard ID and list node addresses, where the first address is primary and the remainder are replicas. Node IDs are generated deterministically from the address. This mechanism primarily exists for testing.

```toml
[topology]
type = "static"
shard_count = 2
num_slot_groups = 64

[topology.static.shards]
0 = { nodes = ["brr-shard0-0.brr-shard0.brr.svc.cluster.local:6379", "brr-shard0-1.brr-shard0.brr.svc.cluster.local:6379"] }
1 = { nodes = ["brr-shard1-0.brr-shard1.brr.svc.cluster.local:6379"] }
```

With `num_slot_groups = 64`, this two-shard config yields:

- 32 slot groups per shard, assigned by Maglev
- Generally non-contiguous slot ranges; inspect `CLUSTER SLOTS` for the derived mapping

When no `topology` section is present, the server defaults to a single-shard topology covering all 16384 slots using the server's bind address. This preserves backward compatibility for standalone deployments.

## Validation

The TopologyManager validates the topology configuration at startup:
- Each shard must have at least one node
- Configured shard count must not exceed `num_slot_groups`
- The derived layout must assign at most `128` slot groups to any shard
- Slot-group ownership must cover `0..16383` exactly once after derivation

## Related

- [Clustering](/concepts/clustering) — Shard/replica model, slot assignment, and scaling concepts
- [Configuration](/getting-started/configuration) — Full config reference including topology section
- [TopologyManager Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/topology-manager.md) — Behavioral contract and known limitations
