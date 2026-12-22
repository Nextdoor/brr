# TopologyManager

Maintains the shard map that brr exposes through Valkey cluster commands.

## Purpose

TopologyManager gives the shard a current view of cluster membership and slot
ownership. Valkey clients depend on that view for `CLUSTER` responses and
`MOVED` routing, so the topology must be valid, deterministic, and resilient to
discovery glitches.

## Responsibilities

- Build an initial topology from config or defaults
- Keep the current topology available to BRR command handlers
- Refresh node membership in Kubernetes deployments
- Derive shard ownership from the configured slot-group layout
- Reject invalid topologies that leave slots uncovered or multiply owned

## Tradeoffs and Constraints

- When no topology config is supplied, brr defaults to a single-shard view so a
  standalone deployment can still serve traffic.
- Slot ownership is deterministic from `num_slot_groups` and shard count. brr
  does not learn slot ranges from runtime traffic.
- Each slot group is mapped to a shard by Maglev hashing (see
  [Slot-Group Assignment](#slot-group-assignment)), the single assignment
  shared by the routing and storage paths.
- `num_slot_groups` is a global runtime setting shared with the manifest
  contract. It must be a power of two in `1..=16384`, and configured shard
  count must not exceed it. Maglev keeps per-shard counts within one of each
  other, so the hottest shard owns exactly `ceil(num_slot_groups / shard_count)`
  groups; that is bounded at `128` per shard, and no shard is ever stranded
  while shard count does not exceed `num_slot_groups`.
- In Kubernetes mode, control-plane failures keep the last successfully
  observed topology in place. Endpoint state is held in the watch's reflector
  store, and rebuilds read that store rather than calling the API, so a rebuild
  cannot fail for a transient reason and is not retried. Recovery from a broken
  or unresumable watch is the watch's own concern: it reconnects with backoff
  and re-lists only then, ending each re-sync with a single rebuild. There is no
  periodic re-list — a timer could only recompute the same store into the same
  answer. The update loop is shutdown-aware and exits promptly when the process
  receives a termination signal.
- In Kubernetes mode, startup does not require every configured shard to have
  been discovered at least once. Shards that have no observed endpoints
  bootstrap as unavailable placeholders so a pod can start before its peers
  in other shards exist. The placeholder identifies the StatefulSet's
  ordinal-0 pod for that service, and the watcher replaces it with real
  endpoints as they appear. This avoids a chicken-and-egg deadlock where
  every shard's first pod would block on its peers.
- Kubernetes topology requires hostname-bearing StatefulSet endpoints. Raw
  IP-only endpoint discovery is invalid because it does not provide stable node
  identity.
- After startup, node identity remains stable across readiness loss, but
  Kubernetes primary/replica role can change when readiness changes.
- In Kubernetes mode, the first ready ordinal is elected as the current
  primary so cluster metadata and `MOVED` routing remain consistent.
  Ordinal ordering is numeric (pod-10 sorts after pod-9), not
  lexicographic.
- Kubernetes may split a service's endpoints across multiple
  EndpointSlices. Endpoints are deduplicated by hostname before ordinal
  sorting; when a pod appears in more than one slice with conflicting
  readiness, the ready copy is preferred.
- Each configured Kubernetes shard must reference a distinct headless
  Service. Duplicate service names are rejected at startup.
- Shard availability is based on whether the current primary is online. In
  Kubernetes mode, a shard with any ready node elects one of those ready nodes
  as primary.
- Topology is client-routing metadata, not a distributed consensus system.
  Different pods may briefly report slightly different replica sets during
  control-plane churn.

## Slot-Group Assignment

Each slot group is mapped to a shard by **Maglev hashing** (Eisenbud, Yi, et
al., NSDI 2016). Routing (`CLUSTER` metadata, `MOVED`) and storage (which SST
files a shard downloads) both derive ownership from this one function, so the
two can never disagree and route a key to a shard that never fetched its data.

The assignment has to satisfy two goals at once, and they pull against each
other: **balance** (shards own roughly equal numbers of groups) and **minimal
movement on reshard** (so a future online reshard can run with each shard
temporarily serving the union of its before/after groups and small transient
load). Why Maglev and not the obvious alternatives:

- A **contiguous split** is perfectly balanced but re-cuts every boundary on a
  reshard, moving ~50–95% of all groups (worst on shrink — dropping a shard at a
  high shard count reshuffles nearly everything).
- **Jump-consistent hashing** (Lamping & Veach) moves the theoretical minimum,
  but at brr's fixed `num_slot_groups = 64` it is only near-uniform: the hottest
  shard runs 1.5–4× the mean past ~5 shards, and it strands shards entirely
  (zero groups) at 22+ shards.

**Maglev gives both.** Its lookup table is sized to `num_slot_groups`, so the
table *is* the slot-group → shard map; the round-robin fill keeps per-shard
counts within **one** of each other (balance identical to the contiguous split)
while moving only ~15–35% of groups per single-shard step — far below a
contiguous re-cut — for grow or shrink by one or more shards (2→3, 2→N, N→2).
Because every shard claims a slot each fill round, no shard is stranded while
shard count does not exceed `num_slot_groups`. This is the groundwork for future
low-impact online resharding (not yet implemented); the assignment exists so it
can be added without rewriting producer output or moving data unnecessarily.

The trade-offs accepted: Maglev does not give jump-hash's *strict* guarantee
that a reshard moves groups only onto the brand-new shard (a few may shuffle
between surviving shards), and it costs an `O(num_slot_groups)` table build per
topology change — negligible at 64 groups, done once per change, not per lookup.
A shard's ownership is generally several non-contiguous slot ranges rather than
one block.

## Cluster-Facing Contract

- The logical slot range `0..16383` must be assigned exactly once.
- Shard ownership is computed by Maglev hashing of slot groups to shards, not
  from producer-declared shard entries.
- A shard generally owns several non-contiguous slot groups; the exposed cluster
  slot ranges are derived from those owned groups, with adjacent groups merged
  into a single range so `CLUSTER` metadata stays compact.
- The configured local `shard_id` must be a valid shard ordinal for the active
  topology; invalid shard identity is a startup error.
- In both static and Kubernetes config, shard ordinal is defined by the
  explicit shard ID keys under `topology.*.shards`.
- Node IDs are stable: the configured `host:port` in static mode, and the
  pod's DNS name and port in Kubernetes mode, whatever endpoint is advertised.
- In static mode, the first configured node is the primary identity and
  remaining nodes are replicas.
- In static mode, runtime process liveness does not change topology metadata
  until restart with updated configuration.
- In Kubernetes mode, when one or more discovered pods are ready, the first
  ready ordinal is primary and all remaining discovered pods are replicas.
- In Kubernetes mode, when no discovered pods are ready, the lowest ordinal
  remains primary with failed health until a ready pod appears again.
- Node health is reported independently of identity, but Kubernetes role is
  recomputed from ordinal-plus-readiness on each valid discovery snapshot.
- When a shard has an online primary, topology exposes that primary as the
  routing target.
- When a previously discovered shard has no online nodes, topology retains
  the known nodes as failed rather than substituting a synthetic address.
  Shards that have never been discovered are a distinct case handled by the
  ordinal-0 placeholder described above.

## Self Identity

Graceful shutdown needs to identify which node in the current topology
represents this process so shutdown-time `CLUSTER` responses can rewrite only
the self entry.

- In Kubernetes mode, self identity is hostname-based and must be available at
  startup, normally via `BRR_POD_NAME` populated from the Kubernetes downward
  API (`fieldRef: metadata.name`). Raw IP-only discovery is insufficient
  because node identity is not stable.
- In static mode, self identity may come from an explicit hostname override or
  from address equivalence between the local bind address and one of the
  configured node addresses.
- With no topology config, self identity defaults to the single node built from
  the server bind address.
- When an explicit hostname is present, it is authoritative and must resolve to
  exactly one node in the local shard. Bind-address matching is only a fallback
  when hostname is unset.
- Address-equivalence matching may normalize short-hostname vs FQDN forms when
  they clearly refer to the same node, but it must not guess across unrelated
  addresses.
- If self identity still cannot be resolved for the active topology, startup
  must fail with a descriptive error rather than silently advertising an
  incorrect peer as self.

## Configuration Modes

### No Topology Config

If no topology is configured, brr exposes a single shard that owns all slots
and all slot groups, and uses the server bind address as the primary node
address.

### Static Topology

Static mode provides explicit node addresses per shard:

```toml
[topology]
type = "static"
shard_count = 2

[topology.static.shards]
0 = { nodes = ["brr-shard0-0.brr.svc:6379", "brr-shard0-1.brr.svc:6379"] }
1 = { nodes = ["brr-shard1-0.brr.svc:6379"] }
```

Behavior:
- `topology.type` selects the mode, and `topology.shard_count` must match the
  number of shard entries
- Static shard entries are keyed by explicit shard ID
- Each shard must list at least one node
- The first node is primary; remaining nodes are replicas
- Slot groups are assigned to shards by Maglev hashing
- Exposed cluster slot ranges are derived from the owned slot groups
- Invalid addresses fail startup
- Configured shard count must not exceed `num_slot_groups`
- The derived layout must give every shard at least one slot group and no more
  than `128`

### Kubernetes Topology

Kubernetes mode discovers nodes from EndpointSlices for one headless Service
per shard:

```toml
[topology]
type = "kubernetes"
shard_count = 2

[topology.kubernetes]
namespace = "brr"
default_port = 6379
# Optional: cluster DNS suffix for the pod FQDNs reported in CLUSTER SLOTS /
# SHARDS / NODES. Defaults to "cluster.local"; override when the cluster's
# kubelet is configured with a non-default clusterDomain.
# cluster_domain = "cluster.local"
# Optional: what to advertise as each node's endpoint, "ip" (default) or
# "hostname". Mirrors Valkey's cluster-preferred-endpoint-type.
# preferred_endpoint_type = "ip"
# Optional: address family advertised in ip mode, "ipv4" (default) or "ipv6".
# ip_family = "ipv4"

[topology.kubernetes.shards]
0 = { service = "brr-shard0" }
1 = { service = "brr-shard1", port = 7380 }
```

Each discovered pod has a fully qualified DNS name of the form
`<pod>.<service>.<namespace>.svc.<cluster_domain>` (e.g.
`brr-shard0-0.brr-shard0.brr.svc.cluster.local`) and an IP address taken from
its EndpointSlice entry. The node ID is always `<dns name>:<port>`: pod IPs
change when a pod is rescheduled, and the ID must stay stable for self lookup
and for clients that key on it.

What brr advertises as the node's endpoint — in `MOVED` redirects and the
endpoint fields of `CLUSTER SLOTS` and `CLUSTER SHARDS` — follows
`preferred_endpoint_type`, matching Valkey 7+:

- `ip` (default) advertises the pod's address of `ip_family` (IPv4 by
  default), the Valkey default. Clients connect without a DNS lookup, so
  reconnects after a failover do not depend on cluster DNS, and clients
  outside the cluster's DNS domain can still route. The DNS name is reported
  as `hostname` metadata. A client that prefers that metadata over the
  endpoint, as Lettuce does when it reads `CLUSTER SHARDS` or `CLUSTER NODES`,
  still resolves the DNS name. A pod with no address of the configured family
  is advertised by its DNS name instead, and a warning is logged once per
  process; an address of the other family is still reported as its `ip`.
- `hostname` advertises the DNS name and reports the IP as `ip` metadata. The
  trailing `<cluster_domain>` is required for layers above the resolver that do
  literal hostname matching — Istio sidecar `egress.hosts`, TLS SAN matching,
  and cross-cluster federation — so such deployments must opt in to this mode;
  a bare IP will not match there.

Dual-stack Services publish one EndpointSlice per address family; a pod's
addresses are merged across them before the family is chosen. When a pod is
listed both ready and unready, only the ready entries' addresses count: the
unready one can be the replaced pod of the same StatefulSet ordinal.

The self pin (see Behavior) advertises the pod IP of the configured family from
the `BRR_POD_IPS` environment variable, a comma-separated list the chart sets
from the downward API (`status.podIPs`). That address takes precedence over the
bootstrap placeholder and over EndpointSlice entries for the local pod, which
can still name the previous pod of its ordinal. When the variable is set but
has no address of the family, the local pod is advertised by DNS name. When it
is unset, the local pod is advertised by DNS name until the watcher discovers
its address, and then keeps the address it was last discovered with.

Behavior:
- `topology.type` selects the mode, and `topology.shard_count` must match the
  number of shard entries
- Kubernetes shard entries are keyed by explicit shard ID
- Startup does not require endpoints to exist for every configured shard.
  Shards without any discovered endpoints bootstrap with a placeholder
  targeting the StatefulSet's ordinal-0 pod and are marked unavailable
  until real endpoints are observed
- Slot groups are assigned to shards by Maglev hashing
- Exposed cluster slot ranges are derived from the owned slot groups
- Discovered pods are sorted in ordinal order
- If one or more discovered pods are ready, the first ready ordinal is primary
  and the remaining discovered pods are replicas
- If no discovered pods are ready, the lowest ordinal remains primary with
  failed health and the shard is unavailable
- If discovery succeeds but returns zero endpoints for a previously known
  shard, brr retains the last known node identities and marks them failed
- If discovery succeeds and some nodes are not ready, those nodes remain in
  cluster metadata with failed health
- If a shard still has at least one ready node, routing remains available for
  that shard because that node is elected primary
- Per-shard port overrides are allowed
- The deployment must allow list and watch access to `EndpointSlice` objects in
  the configured namespace. A `Role` cannot be scoped by label selector, so this
  grant is necessarily namespace-wide and already covers the whole-release watch
- Discovery opens exactly one watch per process, selecting every configured
  shard Service with a set-based `kubernetes.io/service-name in (...)` selector.
  Watching each shard Service separately would make both the open-watch count
  and the per-event rebuild cost scale with the shard count, so cluster-wide
  control-plane load would grow as its square
- That watch's list phase is issued with `resourceVersion=0` / `NotOlderThan` and
  no page limit, so the API server may serve it from its watch cache instead of
  paging through etcd. The two go together: a page limit causes the client to
  drop `resourceVersion` entirely, and a paginated list without one is served
  from etcd rather than the cache. Discovery therefore tolerates a slightly stale
  endpoint set, which the watch stream corrects; the local node is pinned into
  its own shard independently of list results
- Endpoint state is read from the watch's reflector store. Init events are
  buffered and swapped in atomically, so a rebuild never observes a partial
  endpoint set; rebuilds happen on applies, deletes, and the event that closes a
  re-sync

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| No topology config is supplied | A single-shard topology covering all slots is exposed |
| No topology config is supplied and graceful shutdown needs a self node | Self identity resolves from the bind-address-derived single node |
| Static topology config is valid | Topology is built at startup and remains stable until restart |
| Static topology has no explicit hostname override but the bind address uniquely matches a configured node | Self identity resolves from address equivalence and graceful shutdown can rewrite only that node |
| Self identity cannot be resolved for the active topology | Startup fails with a descriptive error |
| A statically configured shard process becomes unreachable | Topology remains unchanged until restart with updated configuration |
| Static topology contains an invalid address | Startup fails with a descriptive configuration error |
| Static topology contains zero shards or a shard with zero nodes | Startup fails with a descriptive configuration error |
| Topology `type` and nested section do not match | Startup fails with a configuration error |
| Configured shard count exceeds `num_slot_groups` | Startup fails with a descriptive configuration error |
| The configured local `shard_id` is not a valid shard ordinal for the active topology | Startup fails before serving |
| Kubernetes mode sees all shard pods ready | Topology includes every discovered node, all healthy |
| A configured Kubernetes shard has never produced any discovered endpoint at startup | The shard is initialized with a placeholder identifying the StatefulSet's ordinal-0 pod at failed health. Startup proceeds so a pod can bootstrap before its peers in other shards exist, and the watcher replaces the placeholder once real endpoints appear |
| A configured Kubernetes shard only returns raw IP endpoints at startup | Topology initialization fails because node identity is not stable |
| The lowest ordinal Kubernetes pod becomes not ready while a higher ordinal pod remains ready | The first ready higher ordinal becomes primary, and the failed lower ordinal remains in topology as a replica with failed health |
| A Kubernetes pod is added or removed | Topology updates without changing slot ownership |
| Kubernetes API list/watch temporarily fails | Last-known topology remains in use. The watch reconnects with backoff, resuming from its last position where it can and re-listing when it cannot, and converges topology with a single rebuild once the re-sync completes. |
| A shard's endpoints are split across several EndpointSlices, or a pod appears in two of them during controller reconciliation | The slices for a shard are merged before extraction and duplicate pods are collapsed by hostname, preferring the ready copy |
| Kubernetes returns an invalid endpoint snapshot after startup, such as a raw IP-only endpoint | The update is rejected and last-known topology remains in use until a valid snapshot is observed |
| A previously discovered shard has zero ready endpoints but still has discovered pods | The shard keeps its node identities with failed health, the lowest ordinal remains primary, and shard routing is unavailable |
| A previously discovered shard disappears from discovery entirely | The last known nodes remain in topology with failed health and no synthetic replacement address |
| A rolling update temporarily reduces the replica set | Topology reflects the new discovered membership set and recovers automatically when pods return |
| Kubernetes EndpointSlices contain duplicate entries for the same pod | Endpoints are deduplicated by hostname; when a pod appears in multiple slices with conflicting readiness, the ready copy, with its addresses, is preferred |
| A Kubernetes shard has more than 9 replicas | Endpoints are sorted by numeric StatefulSet ordinal, not lexicographically, so pod-10 sorts after pod-9 |
| Two configured Kubernetes shards reference the same headless Service | Startup fails with a descriptive configuration error identifying the conflicting shards |

## Related Documentation

- [Cluster Topology Concepts](../concepts/clustering.md)
- [RespProtocolServer](./resp-protocol-server.md)
- [ShardServer](./shard-server.md)
