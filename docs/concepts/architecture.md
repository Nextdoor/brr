# Architecture

Brr is a read-only Valkey-compatible server that serves batch-computed data from SST files (RocksDB's on-disk format). There is no embedded RocksDB write engine — brr reads pre-built SST files directly, avoiding compaction, WAL, and write amplification entirely.

## System Overview

```mermaid
flowchart LR
    Spark["Spark"]
    S3["S3"]

    subgraph cluster["BRR Cluster"]
        subgraph shard0["Shard 0"]
            R0_1["Replica 1"]
            R0_2["Replica 2"]
        end

        subgraph shard1["Shard 1"]
            R1_1["Replica 1"]
            R1_2["Replica 2"]
        end
    end

    Clients["Clients"]

    Spark ==>|"SSTs + manifest"| S3

    S3 -.->|"poll + fetch"| R0_1
    S3 -.-> R0_2
    S3 -.-> R1_1
    S3 -.-> R1_2

    R0_1 ==>|"RESP2"| Clients
    R0_2 ==> Clients
    R1_1 ==> Clients
    R1_2 ==> Clients

    classDef batchStyle fill:#dbeafe,stroke:#3b82f6,stroke-width:2px
    classDef storageStyle fill:#fef3c7,stroke:#f59e0b,stroke-width:2px
    classDef replicaStyle fill:#fed7aa,stroke:#ea580c,stroke-width:2px
    classDef clientStyle fill:#d1fae5,stroke:#10b981,stroke-width:4px,color:#000

    class Spark batchStyle
    class S3 storageStyle
    class R0_1,R0_2,R1_1,R1_2 replicaStyle
    class Clients clientStyle
```

## Process Architecture

Each brr node runs a thread-per-core data plane with a separate Tokio control
plane. The diagram shows the optional CPU-pinned layout (`[threading].pin_cpus = true`); pinning is disabled by default:

```
  Clients (RESP protocol)
     │         │         │         │
     ▼         ▼         ▼         ▼
┌──────────────────────────────────────────────┐
│                brr process                   │
│                                              │
│  ┌────────┐ ┌────────┐ ┌────────┐ ┌───────┐  │
│  │ Core 0 │ │ Core 1 │ │ Core 2 │ │Core N │  │
│  │ pinned │ │ pinned │ │ pinned │ │pinned │  │
│  │ accept │ │ accept │ │ accept │ │ ...   │  │
│  │ +serve │ │ +serve │ │ +serve │ │       │  │
│  └───┬────┘ └───┬────┘ └───┬────┘ └──┬────┘  │
│      │          │          │         │       │
│      └──────────┴─────┬────┴─────────┘       │
│                       ▼                      │
│                ┌─────────────┐               │
│                │  Local NVMe │               │
│                └─────────────┘               │
│                       ▲                      │
│  ┌────────────────────┴───────────────────┐  │
│  │  Control-plane runtime (pinned)        │  │
│  │  poll manifest · download · swap       │  │
│  └────────────────────────────────────────┘  │
└──────────────────────────────────────────────┘
```

- **Serving threads** each run a compio io_uring runtime. Optional CPU pinning assigns one worker per serving CPU and reserves a CPU for control-plane work. Each thread independently accepts connections, parses Valkey commands, and serves reads. No cross-thread coordination on the read path.
- **Storage is read-only and shared.** Serving threads share immutable SST metadata and open runtime-local file descriptors. Buffered io_uring serves reads, with the mmap fast path for page-cache-resident blocks on by default.
- **Control-plane tasks** handle manifest polling, downloads, verification, and snapshot publication. Workers refresh their own read handles; in-flight reads retain their prior view.
- **NVMe storage** provides the data layer. Buffered reads can hit the OS page cache; cold reads fetch from disk via io_uring. Latency depends on the read mode and workload.

This design reduces cross-thread coordination on reads. Scaling still depends on CPU, storage, network bandwidth, and traffic distribution.

## Data Flow

1. **Compute** — Your batch pipeline (Spark, Airflow, etc.) produces data files and a manifest
2. **Publish** — Push files to S3 or a shared filesystem
3. **Detect** — brr nodes discover manifests on the polling interval (30 seconds by default), then download and prepare the data
4. **Swap** — Workers adopt new snapshots without interrupting in-flight reads; opt-in progressive activation replaces one slot group at a time
5. **Serve** — Clients read via RESP, unchanged

## Data Model

```mermaid
flowchart TB
    Cluster["Cluster — 16,384 hash slots"]

    Cluster --> Shard0["Shard 0 — Slots 0–8191"]
    Cluster --> Shard1["Shard 1 — Slots 8192–16383"]

    Shard0 --> R0_1["Replica 1"]
    Shard0 --> R0_2["Replica 2"]

    Shard1 --> R1_1["Replica 1"]
    Shard1 --> R1_2["Replica 2"]

    R0_1 --> R0_1_NS["<pre>Keyspace | Key    | Slot
users    | alice  | 1234
products | laptop | 5678
sessions | x7f2   | 7890</pre>"]
    R0_2 --> R0_1_NS

    R1_1 --> R1_1_NS["<pre>Keyspace | Key    | Slot
users    | bob    | 9012
products | phone  | 12345
sessions | a9c3   | 15678</pre>"]
    R1_2 --> R1_1_NS

    classDef clusterStyle fill:#dbeafe,stroke:#3b82f6,stroke-width:3px
    classDef shardStyle fill:#fef3c7,stroke:#f59e0b,stroke-width:2px
    classDef replicaStyle fill:#fed7aa,stroke:#ea580c,stroke-width:2px
    classDef keysStyle fill:#d1fae5,stroke:#10b981,stroke-width:2px

    class Cluster clusterStyle
    class Shard0,Shard1 shardStyle
    class R0_1,R0_2,R1_1,R1_2 replicaStyle
    class R0_1_NS,R1_1_NS keysStyle
```

The slot ranges and key placements in this diagram are illustrative. Actual
slot-group ownership uses Maglev and is generally non-contiguous.

## Related

- [Data Model](data-model.md) — Keyspaces, key format, routing
- [Clustering](clustering.md) — Shards, replicas, topology discovery
- [Overview](../overview.md) — Problem statement, constraints, tradeoffs
