# ShardServer

Defines the behavior of a single brr shard process from startup through
shutdown.

## Purpose

The shard process owns the lifecycle of one serving shard. It validates
configuration, initializes topology and storage coordination, delays serving
until initial data is ready, runs the BRR and HTTP servers against that shared
state, and shuts down when signaled.

## Responsibilities

- Acquire exclusive ownership of the data directory before any storage work
- Initialize the shard's runtime dependencies in a fixed order
- Enforce startup readiness based on the first successful full reconciliation
- Start and run the RESP data plane and HTTP control plane
- Keep serving current data when later reconciliations fail
- Shut down on SIGINT or SIGTERM

## Tradeoffs and Constraints

- Startup favors predictable BRR readiness while keeping observability
  available. The HTTP control plane and metrics housekeeping start before
  initial reconciliation completes; the RESP data plane does not accept
  traffic until every keyspace that can load has loaded and the pod lacks no
  more keyspaces than the startup allowance (see
  [Coordinator: Startup Readiness](./coordinator.md#startup-readiness)).
- Binding the HTTP control-plane listener is part of startup. If that bind
  fails, the process exits before the RESP data plane starts because
  orchestration would not have reliable liveness or readiness probes.
- In Kubernetes topology mode, EndpointSlice discovery semantics are owned by
  [TopologyManager](./topology-manager.md). Startup requires a successful
  initial list and hostname-based endpoints when endpoints exist. Services with
  no discovered endpoints bootstrap as unavailable topology placeholders so
  peer shards can start without deadlocking on each other.
- After startup, availability takes priority over freshness. Reconciliation
  failures do not stop the listeners if previously served data is still valid.
- After the RESP data plane reaches `Serving`, an unexpected HTTP status
  server exit is treated as a control-plane outage. It is logged, but it does
  not tear down BRR serving; the process continues until SIGINT or SIGTERM.
- Topology is established before storage reconciliation so manifest validation
  can reject incompatible shard layouts.
- Graceful shutdown separates withdrawal from connection draining. Readiness
  fails first while BRR continues normal service, then BRR stops accepting
  new connections while existing connections remain usable until clients leave
  or the shutdown budget expires.

## Execution Modes

The binary supports two modes. Both share the same serving path; they differ
only in how state is initialized.

**Normal mode** (`brr <config-file>`) — production path. Loads configuration,
acquires the PID lock, discovers topology, starts manifest polling and
reconciliation, and waits for initial data before serving.

**In-place mode** (`brr serve-in-place <manifest> [--bind ADDR]`)
— benchmarking and testing path. Hard-links local SST files directly into a
throwaway store directory, skips manifest polling and S3 downloads, and uses a
default single-shard topology.

## Process Lifecycle

### Phase 1: Initialization (normal mode)

Steps execute sequentially. A failure at any step aborts the process.

1. **Parse configuration.** Load and validate the config file.

2. **Acquire PID lock.** Open `{data_dir}/brr.pid` and acquire an exclusive
   `flock`. If the lock is held by another process, wait up to 30 seconds
   before aborting. See [PID Lock File](./pid-lock-file.md).

3. **Build topology and start watchers.** Create the topology manager from
   config. In Kubernetes mode, the initial EndpointSlice list must succeed.
   Endpoint interpretation, including unavailable placeholders for services
   with no discovered endpoints, is defined by
   [TopologyManager](./topology-manager.md). One watch covering all configured shard Services is
   spawned to keep the topology current.

4. **Start storage coordinator.** Create the `Coordinator` and call
   `start_on(control_plane_handle)`. This spawns a manifest poller and a
   reconciliation execution loop on the process control-plane runtime.

5. **Verify store integrity.** After fetching initial manifests, verify
   existing store files against the manifest. Corrupt and orphaned files
   are removed so reconciliation starts from a known-good state. See
   [Startup Store Verification](./coordinator.md#startup-store-verification).

6. **Start the HTTP control plane and metrics housekeeping.** Operators can
   scrape `/metrics`, call `/status`, and receive DogStatsD updates while
   initial reconciliation is still blocked.

7. **Wait for initial reconciliation before BRR serving.** Block the BRR
   data plane until every discovered keyspace that can load has loaded. This
   gate ensures the process never accepts traffic before data is loaded. A
   few keyspaces that keep failing or are held back do not hold it closed,
   but it stays closed while a failing keyspace is inside the failed-load
   wait, while more keyspaces are missing than the startup allowance, and
   until at least one keyspace has loaded; see
   [Coordinator: Startup Readiness](./coordinator.md#startup-readiness).

### Phase 1: Initialization (in-place mode)

1. **Parse arguments.** Extract manifest path and bind address.

2. **Acquire PID lock.** Same as normal mode, on the derived data directory.

3. **Build default topology.** Single shard owning all 16384 slots.

4. **Load manifests and hard-link SST files.** Parse the manifest, hard-link
   files into the store directory, and open shared SST metadata stores for
   each keyspace.
   No S3 downloads or background polling.

### Phase 2: Serving

After storage initialization, three subsystems run concurrently:

- **HTTP status server.** Spawned as a tokio task. Serves health, startup,
  status, and metrics endpoints. `/startup` returns `503` while the local
  lifecycle phase is `Starting`, returns `200` only once the RESP data plane
  reaches `Serving`, and flips back to `503` during shutdown phases. The listen
  socket is bound before the RESP data plane can enter `Serving`; startup
  aborts if the bind fails. If the task exits after BRR is already serving,
  the error is logged and BRR continues serving.

- **Metrics housekeeping loop.** Spawned as a tokio task on a 5-second
  interval. Publishes the per-worker data-plane metric aggregation and runs
  Prometheus recorder upkeep.

- **RESP protocol server (data plane).** Spawns N OS threads, each with its
  own compio runtime and `SO_REUSEPORT` listener. The calling task
  waits for initial reconciliation before spawning these threads, then parks
  after spawning them — the uring threads handle all data-plane IO. Each thread
  maintains per-keyspace `StoreHandle`s and refreshes them when the coordinator
  broadcasts a new SST snapshot.

The process remains in this phase until a signal arrives.

### Phase 3: Shutdown

Shutdown is triggered by **SIGINT** or **SIGTERM**. Both signals have identical
behavior. The lifecycle phase advances `Serving → Propagating → Draining →
ForceClose? → Done`; each transition is observable via the
`brr_server_phase` metric.

1. **Fail readiness probe (`Propagating`).** The HTTP `/startup` endpoint
   begins returning `503 Service Unavailable` so Kubernetes removes the pod
   from Service endpoints. `/health`, `/status`, and `/metrics` remain
   available. The RESP data plane keeps accepting connections and serving
   normal responses during this window so already-routed handshakes still
   succeed while endpoint removal and client cluster-state refresh propagate.
   Cluster metadata commands stop advertising the local node as soon as this
   phase starts whenever another online node of its shard is known, so a
   client that refreshes from the withdrawing node learns the post-shutdown
   layout instead of re-learning the node that is leaving. If the local node
   is the shard's primary, the first other online node is advertised as
   primary, matching the election peers make once readiness propagates. If no
   other node of the shard is online, the local node stays advertised.
   The duration is `[server].propagation_delay_secs`; operators should size it
   for the full withdrawal propagation budget, not only the kubelet probe
   period.

2. **Stop accepting and drain existing connections (`Draining`).** BRR
   listeners stop calling `accept()`. New connection attempts should fail
   quickly (connection refused/reset) or observe EOF from a raced accept.
   Existing connections remain usable:
   - Idle connections stay open and may issue additional commands.
   - Connections currently executing a command finish and flush that command.
   - Non-data commands remain available. Cluster metadata commands keep the
     shutdown-aware view from `Propagating` and now withdraw the local node
     even when no other node of its shard is online.
   - Key-routed data commands for slots owned by this local shard return
     `MOVED <slot> <host>:<port>` to the current known non-local primary when
     one exists. While topology still lists the local node as primary, that is
     the first other online node of the shard — the same node cluster metadata
     advertises as primary. The server must not redirect to itself. If no
     other online node is known, it follows the normal unavailable-shard
     behavior rather than inventing a route.
   - The wait is bounded by `[server].drain_timeout_secs` (default 30 s). If all
     connections close before the deadline, shutdown proceeds immediately.

3. **Force-close (`ForceClose`).** If `drain_timeout_secs` expires with
   connections still active, the process advances to `ForceClose` and
   continues shutdown anyway; remaining sockets receive a TCP RST when the
   process exits. This is logged as a warning so operators can detect
   long-running clients that need timeout tuning.

4. **Stop background reconciliation.** Signal the `Coordinator` to stop
   manifest polling and any in-progress downloads. Pending downloads are
   abandoned — they will be retried on next startup.

5. **Close storage.** Drop all `StoreHandle`s and close the underlying SST
   metadata stores. This unmaps memory-mapped files and releases file
   descriptors.

6. **Release PID lock and exit (`Done`).** Close the PID lock file
   (releasing the `flock`) and exit with status 0.

The wall-clock budget is `propagation_delay_secs + drain_timeout_secs` plus a
small allowance for coordinator stop and storage close. Configure
Kubernetes' `terminationGracePeriodSeconds` to comfortably exceed that sum.

### SIGKILL and crashes

If the process is killed by SIGKILL, OOM-kill, or a crash (e.g. SIGSEGV),
cleanup code does not run. The kernel still closes all file descriptors —
which releases the `flock` on the PID lock — and reclaims all resources.
The system returns to a clean state without manual intervention.

## Behavioral Scenarios

### Startup

| Scenario | Expected Behavior |
|----------|-------------------|
| Configuration or topology initialization fails | Process exits with a non-zero status and no listeners start |
| Data directory is locked by another process | Waits up to 30 s, then aborts with an error identifying the holder |
| Kubernetes API initial list fails | Process exits with a non-zero status and no listeners start |
| Kubernetes topology has a configured shard service with no discovered endpoints | TopologyManager starts that shard as an unavailable placeholder; startup continues |
| Kubernetes topology discovers endpoints without hostname identity | Process exits with a non-zero status and no listeners start |
| HTTP control-plane listener cannot bind | Process exits with a non-zero status and the BRR listener does not start |
| The manifest source is empty at boot | HTTP remains available for `/health`, `/status`, and `/metrics`; `/startup` returns 503 and the BRR listener does not start |
| Manifest fetch or parse keeps failing during boot | HTTP remains available for observability; `/startup` returns 503, reconciliation keeps retrying, and the BRR listener does not start |
| Startup verification detects and removes corrupt store files | Reconciliation re-downloads them; total startup time increases |
| The first successful reconciliation of all keyspaces completes | BRR begins accepting traffic and `/startup` returns 200 after the BRR server enters `Serving` |

### Serving

| Scenario | Expected Behavior |
|----------|-------------------|
| A later manifest fetch, parse, or reconciliation fails | Existing data keeps serving; background reconciliation retries |
| HTTP status server exits unexpectedly after BRR is serving | Error is logged; BRR keeps serving until a normal shutdown signal |
| SST snapshot changes after reconciliation | Uring threads refresh only the changed keyspace handles |
| Kubernetes endpoint changes | Topology is atomically swapped; new cluster commands reflect the update |

### Shutdown

| Scenario | Expected Behavior |
|----------|-------------------|
| SIGINT or SIGTERM received | Readiness fails immediately; BRR keeps accepting during `Propagating`, then stops accepting new connections in `Draining`; clean exit |
| New BRR connection arrives during `Propagating` | Connection is accepted and served normally |
| Client refreshes cluster metadata from the withdrawing node during `Propagating` | The local node is not advertised while another online node of its shard is known; data commands are still served locally |
| New BRR connection arrives during `Draining` | Connection fails quickly or reaches EOF; no new long-lived client is admitted |
| Existing BRR connection issues a local-shard data command during `Draining` | Returns `MOVED` to the current known non-local primary when available; otherwise follows unavailable-shard behavior |
| Existing BRR connection is idle during `Draining` | Remains open until the client closes it or the drain timeout forces shutdown |
| All connections drain before timeout | Process exits promptly with status 0 |
| Drain timeout expires with active connections | Remaining connections are forcibly closed; process exits with status 0 |
| SIGKILL received | Process dies immediately; kernel releases PID lock and all resources |
| Process crashes (SIGSEGV, panic) | Same as SIGKILL — kernel cleans up |
| OOM-kill | Same as SIGKILL — kernel cleans up |

## Metrics

The server publishes its lifecycle phase as a one-hot gauge family, recorded
through the shared [metrics infrastructure](./metrics.md):

| Metric | Type | Meaning |
|--------|------|---------|
| `server.phase` | Gauge | Local server lifecycle phase for this process, emitted as one series per phase label |

`server.phase` labels:

| Label | `ServerPhase` |
|-------|---------------|
| `phase="starting"` | `Starting` |
| `phase="serving"` | `Serving` |
| `phase="propagating"` | `Propagating` |
| `phase="draining"` | `Draining` |
| `phase="force_close"` | `ForceClose` |
| `phase="done"` | `Done` |

Exactly one phase member should be `1` at a time; the other phase members
should be `0`. This metric is local-only: it describes the lifecycle of the
current process, not peer reachability in cluster topology.

## Related Documentation

- [PID Lock File](./pid-lock-file.md)
- [Coordinator](./coordinator.md)
- [HttpStatusServer](./http-status-server.md)
- [RespProtocolServer](./resp-protocol-server.md)
- [TopologyManager](./topology-manager.md)
- [Overview](../overview.md)
