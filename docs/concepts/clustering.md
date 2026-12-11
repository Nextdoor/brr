# Clustering

A brr cluster partitions data across **shards** and replicates each shard
across **replicas**. Between Valkey hash slots and shards, brr introduces
**slot groups** as an intermediate partitioning layer. This mirrors the Valkey
cluster model at the client boundary while decoupling producer output from
runtime shard count.

## Shards vs Replicas

A **shard** owns a set of slot groups — assigned by Maglev hashing —
and therefore the corresponding hash slots. A **replica** is an additional
process serving the same shard: same slot groups, same data files, same
configuration. Multiple replicas increase read throughput and availability but
do not partition data further.

```
Cluster (16384 slots)
├── Shard 0  (slots 0-5460)
│   ├── brr-shard0-0   ← "primary" (ordinal 0, first in list)
│   ├── brr-shard0-1   ← replica
│   └── brr-shard0-2   ← replica
├── Shard 1  (slots 5461-10922)
│   ├── brr-shard1-0   ← "primary"
│   └── brr-shard1-1   ← replica
└── Shard 2  (slots 10923-16383)
    └── brr-shard2-0   ← "primary" (single node, no replicas)
```

The contiguous slot ranges above are illustrative. In practice slot groups are mapped to shards by Maglev hashing, so a shard usually owns several non-contiguous slot ranges (see [Slot Groups → Runtime shard assignment](/concepts/slot-groups)).

**Key points:**
- Every node within a shard loads the same manifest source independently; versions may differ while updates propagate
- In static topology the first configured node is primary. Kubernetes topology elects the lowest ready ordinal; when none are ready, the lowest ordinal remains the failed primary
- `READONLY` is accepted as a compatibility no-op. Clients decide whether to route reads to replicas
- Routing follows the current primary so cluster metadata and `MOVED` responses stay aligned

## Topology

Similar to Valkey, each node is responsible for a subset of the keyspace, which
dictates which data files it downloads from the producer manifest.

- brr uses the Valkey-compatible hash-slot scheme: `CRC16(key) mod 16384`
- Hash slots are grouped into fixed slot groups
- Runtime topology assigns slot groups to shards by Maglev hashing
- Producer manifests stay shard-agnostic and are keyed by slot group
- All nodes load the same topology configuration for consistent routing

## Scaling Operations

### Adding replicas (no resharding)

Adding replicas increases read capacity without changing the data layout. The new node downloads data from S3, joins topology automatically, and begins serving. Existing nodes are unaffected. No data movement occurs.

### Changing shard count

Because producer output is partitioned by slot group instead of by shard, brr
can change shard ownership by changing runtime topology metadata. The producer
does not need to rewrite SST files for the new shard count as long as
`num_slot_groups` stays fixed and the new shard count does not exceed it.

Slot groups are assigned to shards by **Maglev hashing**, chosen to get both
even balance and low movement on a reshard — the two properties the naive
alternatives could not provide together. A contiguous split is perfectly
balanced but re-cuts every boundary on a reshard (moving ~50–95% of groups, and
worst on shrink). Jump-consistent hashing moves the bare minimum but, at brr's
fixed `num_slot_groups = 64`, leaves shards 1.5–4× imbalanced past ~5 shards and
strands shards entirely past 21. Maglev keeps per-shard counts within one of
each other (balance as tight as the contiguous split) while moving only ~15–35%
of groups per single-shard step — far below a contiguous re-cut — so it is cheap
to grow or shrink by one or more shards (2→3, 2→N, N→2).

This is the groundwork for low-impact online resharding. The goal is that a
reshard can run as a transition in which each shard temporarily serves the union
of its "before" and "after" slot groups; because the moved set is small, the
transient extra data each shard fetches and holds on both sides of the move is
small too. Online resharding itself is not yet implemented; the assignment is in
place so it can be added later without changing the producer contract or the
data already on disk.

The topology change still has to be rolled out safely, but the data contract is
no longer tied directly to the old shard count.

With NVMe, shard count is often driven by throughput, not storage. Using the 1.5 TB per-node capacity listed in [Deployment](/operations/deployment), three i8g.2xlarge shards provide about 4.5 TB before allowing for update overlap; replicas duplicate that data rather than increasing unique capacity. You typically add shards when QPS outgrows the current node count — not when data outgrows memory, which is the constant pressure in ElastiCache. Resharding events should be rare.

### Vertical scaling

In addition to horizontal scaling (more shards or more replicas), brr scales well vertically due to the share-nothing thread-per-core model. This allows selecting different instance sizes and different combinations of storage/memory/CPU performance and capacity.

## Important Technical Decisions

### Slot Assignment Strategy

brr uses static topology metadata for shard membership and derives shard
ownership from the configured slot-group layout, mapping each slot group to a
shard with Maglev hashing. This is simpler than gossip-based discovery, aligns
with the read-only, batch-updated data model, and keeps both balance tight and
the data moved by a reshard low. Resharding changes runtime slot-group
assignment rather than producer output.

### Replica Model

- Replicas serve read traffic only, consistent with Valkey `READONLY` mode
- Primary and replicas fetch the same source files independently. There is no peer replication, but polling and activation lag can leave replicas on different versions
- Clients can send `READONLY` command to explicitly read from replicas
- For protocol compatibility, one node per slot range is designated the current "primary" in `CLUSTER SHARDS` and `CLUSTER NODES`
- `CLUSTER SLOTS` is a routing-oriented view; it only reports shards with an online primary

## Related

- [Slot Groups](/concepts/slot-groups) — The intermediate partitioning layer
- [Deployment](/operations/deployment) — Topology discovery, Kubernetes deployment, and static configuration
- [Data Model](/concepts/data-model) — How producer manifests map to slot groups
