# RespProtocolServer

Exposes brr data and cluster metadata over a Valkey-compatible RESP2/RESP3 interface.

## Purpose

RespProtocolServer is the shard's client-facing surface. It accepts TCP
connections, parses RESP commands, serves the read-only command set that brr
supports, and returns cluster metadata so standard Valkey clients can route
requests correctly.

## Responsibilities

- Accept and manage Valkey client connections
- Parse RESP commands and return RESP responses (RESP2 by default, RESP3 when
  negotiated via `HELLO 3`). A RESP2 connection never receives a RESP3-only
  frame: as in Valkey, a null is sent as `$-1` or `*-1`, a map as a flat
  array of its keys and values, twice the entry count, and a verbatim string
  as a bulk string. `CLUSTER NODES`, `CLUSTER INFO` and `INFO` are `txt`
  verbatim strings (`=`) on RESP3, as Valkey sends them
- Serve read-only data commands for local keys
- Return cluster metadata and redirections for non-local keys
- Enforce per-connection safety limits so one client cannot monopolize the
  shard

## Tradeoffs and Constraints

- brr implements a compatibility subset, not the full Valkey command surface.
- The server is read-only. It does not proxy writes or cross-shard reads.
- Keys must carry an explicit keyspace prefix so brr can route them to the
  correct keyspace store.
- Connection limits and backpressure favor protecting overall availability over
  maximizing throughput for one misbehaving client.
- Cluster metadata preserves stable node identity across readiness changes, but
  Kubernetes primary/replica role can change when readiness changes.
- In Kubernetes mode, brr elects the first ready ordinal as the current
  primary so cluster metadata and `MOVED` responses stay aligned.
- When the owning shard has no online nodes, the server favors explicit
  failure over inventing a routing target.
- During graceful shutdown, `Draining` means no new client connections are
  admitted, but already-open connections remain usable until they close or the
  drain budget expires.

## Compatibility Verification

Valkey's behavior, not our reading of it, is the reference for what brr
sends. The golden test `replies_match_recorded_valkey`
(`crates/brr-server/src/resp_protocol_server/tests/valkey_golden.rs`) sends
brr the same command scripts that real Valkey answered, and compares the
replies frame by frame against the bytes recorded from each pinned Valkey
release in `crates/brr-server/testdata/valkey/<version>/`. It runs on both
protocols. Each server's own node ID, IP, port and version, and the client
ID, are masked only where a reply reports them and only when they are that
server's values (the client ID: any positive integer), and INFO is compared
by layout, section and field names, and values (the few that differ
between any two processes, such as uptime, only by shape). A
difference brr keeps, on purpose or as recorded in an issue, must be listed
in the test's `DIVERGENCES` with the reason. A new difference, or a listed
one that no longer occurs, fails the test, and so does a change in which
versions, protocols and commands a listed difference occurs on (pinned in
`testdata/valkey/excused.txt`). When this spec and a recording disagree,
the recording wins and the spec is wrong, except for the differences listed
in `DIVERGENCES`.

## Key and Routing Semantics

- Data keys use the format `keyspace:raw_key`
- A missing or empty keyspace prefix returns an `ERR invalid key format...`
  response
- Hash-slot routing uses the full key
- The owning shard is determined by the runtime slot-group mapping for the
  computed hash slot
- If a key belongs to a different shard and that shard has an online primary,
  the server returns `MOVED <slot> <host>:<port>` to that primary
- While the local server phase is `Draining`, a key-routed data command for a
  slot owned by this process's local shard is treated as a withdrawal redirect:
  if the current topology has a different online primary for that shard, the
  server returns `MOVED <slot> <host>:<port>` to that node instead of serving
  local data. If topology still lists the local node as primary, the server
  redirects to the first other online node of the shard, matching the primary
  that `CLUSTER SLOTS/SHARDS/NODES` advertise. The server must not return
  `MOVED` to itself.
- If the owning shard has no online nodes, the server returns a Valkey-style
  cluster-down error instead of `MOVED`
- After slot routing, a keyspace that does not exist locally is treated as a
  miss: GET/MGET return null and EXISTS contributes zero
- Multi-key commands follow Valkey Cluster slot rules. `MGET` and `EXISTS`
  require every key in the request to hash to the same slot.
- If a multi-key request spans more than one slot, the server returns
  `CROSSSLOT Keys in request don't hash to the same slot`.

## Supported Commands

| Command | Behavior |
|---------|----------|
| `GET key` | Returns bulk string or null |
| `MGET key [key...]` | Returns results in request order; all keys must hash to the same slot |
| `EXISTS key [key...]` | Returns the count of existing keys; all keys must hash to the same slot |
| `SCAN cursor [MATCH pattern] [COUNT count]` | Iterates keys; see below |
| `PING [message]` | Returns `PONG` or echoes the message |
| `ECHO message` | Echoes the message |
| `CLUSTER SLOTS` | Returns a legacy routing view aggregated from shard-owned slot-group ranges; Kubernetes omits shards without an online primary, while static mode reflects the configured routes. From local `Propagating`, it must not advertise the withdrawing local node while another online node of its shard is known; if the local node is the shard's primary, the first other online node is advertised as primary instead. With no other online node, the local node stays advertised until `Draining` |
| `CLUSTER SHARDS` | Returns shard membership with stable node identity and current role/health metadata; a node's `health` is `online` or, as in Valkey, `fail`. Each shard and each node is a map, as in Valkey: a RESP3 map, or a flat key-value array on RESP2. Follows the same withdrawal rule as `CLUSTER SLOTS`; the withdrawing local node is advertised as an unavailable replica |
| `CLUSTER NODES` | Returns cluster membership in Valkey-compatible text form, including failed-node flags and the `myself` flag on the answering node's line. Follows the same withdrawal rule as `CLUSTER SLOTS`; the withdrawing local node is flagged as a failed replica |
| `CLUSTER INFO` | Returns cluster health and slot summary based on routing availability |
| `CLUSTER KEYSLOT key` | Returns the Valkey cluster slot for the key |
| `READONLY`, `READWRITE`, `ASKING` | Return `OK` for client compatibility and do not change routing behavior |
| `INFO [section]` | Returns server and storage information; unknown sections return an empty payload. The Server section includes `availability_zone` only when the `TOPOLOGY_ZONE` env var is set to a non-blank value (populated by the Helm chart via the K8s downward API) |
| `HELLO [protover [AUTH ...]]` | Negotiates protocol version; see below |
| `COMMAND`, `COMMAND DOCS [cmd...]` | Return empty replies for compatibility: `COMMAND` an empty array, `COMMAND DOCS` an empty map as in Valkey (`*0` on RESP2) |
| `BRR STATUS` | Returns the same JSON status payload as the HTTP `/status` endpoint |

Node addresses in the CLUSTER replies follow Valkey 7+. `host` below is the
node's advertised endpoint (see the topology manager's
`preferred_endpoint_type`), `ip` its IP, and `hostname` its DNS name:

- `CLUSTER SLOTS` lists each node as `[host, port, id, metadata]`. The
  metadata is always present, possibly empty, and holds whichever of `ip` and
  `hostname` is known and is not `host`. It is a map, as in Valkey: a RESP3
  map, or a flat key-value array on RESP2.
- `CLUSTER SHARDS` lists each node's fields in Valkey's order: `id`, `port`,
  `ip`, `endpoint` (= `host`), `hostname` (only when known), `role`,
  `replication-offset`, `health`.
- `CLUSTER NODES` writes the address field as `ip:port@cport[,hostname]`,
  always with the IP whatever endpoint is advertised. brr runs no cluster bus,
  so `cport` is `0`.
- `MOVED` redirects name `host:port`.
- When a node's IP is not known (a static node configured by name, or a
  Kubernetes shard with no pod discovered yet), `host` stands in for it.

Unsupported commands, including writes such as `SET`, return Valkey-style
unknown-command errors.

## HELLO

`HELLO` negotiates the RESP protocol version for the connection:

- `HELLO` with no arguments returns server info in the current protocol: a
  flat array of alternating keys and values on RESP2 (the default), or a map
  on RESP3.
- `HELLO 2` explicitly selects RESP2 and returns server info.
- `HELLO 3` switches the connection to RESP3 and returns server info as a
  RESP3 map. The switch takes effect immediately — the HELLO response itself
  is serialized in RESP3.
- `HELLO` with an integer version other than 2 or 3 (such as `HELLO 4`)
  returns `-NOPROTO unsupported protocol version`, with `NOPROTO` as the error
  code and no `ERR` prefix, as Valkey does, and leaves the protocol unchanged.
  A version that is not an integer returns an `ERR` error.
- The `AUTH` argument is accepted syntactically but ignored — brr does not
  require authentication.
- The server info has Valkey's fields in Valkey's order: `server` (`brr`),
  `version`, `proto`, `id`, `mode` (`cluster`), `role`, `modules` (always
  empty), then `availability_zone` when this node has one, as Valkey 9.2
  sends it. `id` is the connection's client ID: unique for the life of the
  process, starting at 1, and the same on every `HELLO` on one connection.

## SCAN

Wire behavior:

- `SCAN cursor [MATCH pattern] [COUNT count]` returns a page of keys followed
  by a continuation cursor.
- `MATCH pattern` applies a Valkey-style glob (`*`, `?`, `[…]`, `\` escapes) to
  the full byte string of each candidate key. `:` has no special meaning to the
  matcher — it is a literal byte that happens to be the storage-partition
  boundary in brr.
- Without `MATCH`, every active key is a candidate.
- Returned keys are the full key bytes in `keyspace:raw_key` form, byte-for-byte
  as they would be addressable by `GET` / `EXISTS`.
- `COUNT` defaults to `10`; `COUNT 0` is treated as `1`; values above `100000`
  are rejected.
- `COUNT` remains a hint, not a hard cap. The server may return more than
  `COUNT` keys per call when a coarse storage cursor would otherwise stall, or
  fewer when most candidates are filtered out by `MATCH`. The only guarantees
  are convergence in a bounded number of pages and that no unread key in a
  stable snapshot is skipped. If advancing a coarse cursor would require more
  than `100000` keys in one call, SCAN returns an error instead of truncating
  the response.
- Cursor `0` means start or complete. Other cursors are decimal encodings of a
  packed 64-bit value: `keyspace_id | version | opaque storage cursor`. The
  storage-owned portion of the cursor is opaque above `brr-storage`; the RESP
  layer does not expose slot-group or engine iterator state directly.
- In atomic mode, the wire-visible SCAN version is a 5-bit wrapping projection
  of the internal `SnapshotIdentifier`, so it is only a best-effort stale-cursor detector. If a
  keyspace still exists and the cursor's 5-bit snapshot version does not match
  the current 5-bit projection, the next SCAN call restarts that keyspace from
  the beginning instead of failing. If the two projections collide, which
  happens when the snapshot was replaced a multiple of 32 times, the stale
  cursor is accepted and resumes at an arbitrary place in the new snapshot, so
  that scan can repeat or skip keys, or end early.
- With progressive activation enabled, the version instead projects the generation
  of the cursor's next slot group into five bits. Local group ordinals remain
  stable, including empty groups, with at most 128 locally assigned groups.
  Replacing another group does not invalidate the cursor; replacing its own
  group restarts that group from its beginning. Cursor generation is only a
  best-effort stale detector: it can alias after 32 replacements of the same
  group, and that scan can then repeat or skip keys of the group, or leave it
  early. A cursor ordinal outside the local layout returns `ERR invalid cursor`.
- If a cross-keyspace cursor points at a removed keyspace, SCAN advances to the
  next greater active keyspace ID.
- An invalid cursor returns `ERR invalid cursor`.

Implementation note — keyspace pruning:

The server uses the pattern's longest literal prefix (bytes up to the first
`*`, `?`, `[`, or `\`) to prune which keyspaces it opens during iteration. If
that prefix contains a `:`, the bytes before it pin the keyspace name and only
that one keyspace is iterated. Otherwise, only keyspaces whose name starts with
the prefix are visited. Each candidate key is then verified against the full
pattern via `glob_match`, so pruning is purely an optimization and never
changes the result set relative to scanning every key. Internal storage
batches are bounded at `4096` keys per call when full-pattern verification is
required; trivial-tail patterns (literal prefix followed only by `*`) batch by
`COUNT` instead.

## Connection Safety Limits

| Threat | Config | Default | Behavior |
|--------|--------|---------|----------|
| Connection floods | `max_connections` | `10000` | Accept, send `-ERR max number of clients reached`, close |
| Slow readers | `write_timeout_secs` | `30` | Drop the connection if a write stalls |
| Idle connections | `read_timeout_secs` | `0` (disabled) | Drop the connection if no data arrives when enabled |
| Pipeline bombs | `max_pipeline_depth` | `64` | Process commands in bounded batches of up to 16 concurrent commands — a depth-1 batch is awaited directly, deeper batches via `join_all`; MGET and EXISTS chunk key lists to this limit. The first poll runs every command in submission order, so commands needing no I/O (page-cache-resident GETs, PING/ECHO, bloom/index misses) complete inline with no task spawn; suspended commands resume in place with their io_uring submissions batched into one SQ flush, and responses keep pipeline order |
| Slow consumers | `client_output_buffer_limit` | `128 KiB` | Flush and apply backpressure before reading more commands |
| Stalled flushes | `client_stall_timeout_secs` | `5` | Drop the connection if a forced flush cannot make progress |
| Read buffer overflow | `max_read_buffer_size` | `64 KiB` | Drop the connection if unparsed input grows past the limit |
| Unbounded block reads | `max_concurrent_reads_per_thread` | `128` | Bound concurrent storage-access reads per thread via a semaphore; each operation holds one permit for the duration of its block read and value extraction; connections that exceed the limit await until permits are freed |
| Dead peers | `keepalive_secs` | `300` | Enable TCP keepalive probes |

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| `GET` for a local existing key | Returns the stored value as a bulk string |
| `GET` for a local missing key | Returns null |
| `GET` for a key without a keyspace prefix | Returns an invalid-key-format error |
| `GET`, `MGET`, or `EXISTS` for a remote-slot key whose shard has an online primary | Returns `MOVED` before serving data |
| `GET`, `MGET`, or `EXISTS` for a local-slot key on an existing connection during `Draining` | Returns `MOVED` to the current known non-local primary when available; otherwise follows unavailable-shard behavior |
| `GET`, `MGET`, or `EXISTS` for a key whose owning shard is currently unavailable | Returns a cluster-down error instead of `MOVED` |
| `GET`, `MGET`, or `EXISTS` for a key on a statically configured shard whose process is down | Still returns `MOVED`, because static mode does not revise topology from runtime liveness |
| The lowest ordinal pod is failed but a higher ordinal pod is ready | Topology promotes the first ready ordinal to primary, and both metadata and `MOVED` use that node |
| `MGET` for local keys that all hash to the same slot | Returns an array in request order |
| `MGET` or `EXISTS` with keys in different slots | Returns `CROSSSLOT Keys in request don't hash to the same slot` |
| `MGET` with more keys than `max_pipeline_depth` in a single keyspace | Transparently chunks lookups and reassembles results in request order |
| `MGET` where a keyspace store returns an error | Returns a command-level error for the entire request; the command handler fails the whole request rather than returning partial results |
| `EXISTS` for local keys that all hash to the same slot | Returns the total count of existing keys |
| `SCAN 0` with no `MATCH` | Iterates every active key in stable keyspace-ID order |
| `SCAN 0 MATCH users:admin* COUNT 100` | Returns keys starting with `users:admin` (single keyspace pinned by literal prefix) |
| `SCAN 0 MATCH keyspace_a*` | Iterates every key whose full name starts with `keyspace_a` — visits every keyspace whose name starts with `keyspace_a` (e.g. `keyspace_a`, `keyspace_a1`, `keyspace_abc`) and returns matching keys from each |
| `SCAN 0 MATCH *foo` | Iterates every keyspace and returns keys whose full name ends in `foo` |
| `SCAN 0 MATCH missing*` | Returns an empty page when no keyspace name starts with `missing` |
| `SCAN 0 MATCH users:* COUNT 100001` | Returns `ERR SCAN COUNT exceeds maximum 100000` |
| `SCAN` with an invalid cursor | Returns `ERR invalid cursor` |
| `READONLY`, `READWRITE`, or `ASKING` | Returns `OK` without changing routing behavior |
| `COMMAND` | Returns an empty array |
| `COMMAND DOCS` | Returns an empty map on RESP3 (`%0`) and an empty array on RESP2 (`*0`) |
| `BRR STATUS` | Returns the shard status JSON payload |
| A Kubernetes-discovered shard has no online nodes | `CLUSTER SLOTS` omits that shard, `CLUSTER SHARDS` keeps that shard with its slots and node identities and each node's `health` set to `fail`, `CLUSTER NODES` keeps the failed node identities, and data commands return a cluster-down error |
| A statically configured shard process is down | `CLUSTER SLOTS`, `CLUSTER NODES`, and `CLUSTER INFO` still reflect the configured topology, and clients only discover the outage when they follow the configured route |
| The connection limit is reached | The server accepts the socket, sends the max-clients error, and closes it |
| A new client connects after the server enters `Draining` | The listener no longer admits long-lived connections; the client sees connection failure or EOF |
| An existing client remains connected after the server enters `Draining` | The connection continues processing commands until the client closes or the drain deadline forces shutdown |
| A client stops reading or sends unbounded partial input | The server drops that connection once the relevant safety limit is exceeded |
| `HELLO 3` on a fresh connection | Switches the connection to RESP3; the response is a RESP3 map with server info |
| `HELLO` with no arguments | Returns server info in the current protocol without changing it |
| `HELLO 4` or any unsupported version | Returns `-NOPROTO unsupported protocol version` and keeps the current protocol |
| `HELLO 2` after a prior `HELLO 3` | Downgrades the connection back to RESP2 |

## Thread-Per-Core Network Data Plane

The server includes a `compio`-based network data plane that serves data
commands directly from per-thread SST handles, bypassing the coordinator
dispatch path entirely.

### Architecture

N OS threads are spawned, each running its own `compio` io_uring runtime with
a `TcpListener` bound to the same address via `SO_REUSEPORT`. The kernel
hashes each incoming connection to one listener; the accepting thread then
places it on the least-loaded thread (see *Connection Placement* below).

Each worker hosts an `EngineKeyspaceAccessCell` that owns the current
storage-owned access facade. All
commands share a single execution path; data commands (GET, MGET, EXISTS,
SCAN) are resolved through that facade — zero channel dispatch,
zero cross-thread contention on the data path. The facade owns per-keyspace
read handles, read limiting, query-activity marking, command counters, and
SCAN state. Non-data commands (PING, CLUSTER, INFO, etc.) are handled inline
without storage access.

### Connection Placement

The kernel's `SO_REUSEPORT` selection is a hash of the connection 4-tuple and
is the only placement decision the kernel makes: connections are never
rebalanced once accepted. With long-lived clients, hash noise (about ±8% per
thread at a few hundred connections; the worst thread typically 15–25% over
the mean) is frozen in until clients reconnect, and connections on the hot
thread pay proportionally more head-of-line delay behind their neighbours'
batches.

When `[server].accept_balancing` is on (the default; `BRR_ACCEPT_BALANCING=0`
disables it at startup), the accepting thread corrects placement at accept
time:

- Every thread's live connection count lives in a shared per-thread array
  (`RespProtocolServer::connections_by_thread`). After the connection-limit
  check, the accepting thread picks the thread with the fewest live
  connections, resolving ties in favour of itself so an already-balanced deal
  is never moved.
- Selection and reservation are one optimistic operation. The accepting thread
  compare-exchanges the chosen thread's observed count; if another acceptor
  changed it first, selection is retried against current counts. The successful
  reservation is therefore visible before the target has adopted the
  connection, without allowing concurrent acceptors to stampede one stale
  minimum.
- If the chosen thread is the accepting thread, the connection runs there as
  before. Otherwise the socket is `dup`'d into a plain descriptor, the
  acceptor closes its own copy, and the descriptor is sent over the target's
  handoff channel together with both accounting slots (pod-wide and
  per-thread). The target's adoption loop wraps it in a runtime-local stream
  and runs the ordinary connection task. `connection.handoff` counts these.
- Both slots release when the connection task ends, or when an unadopted
  handoff message is dropped, so the counts stay exact through clean close,
  error, failed handoff, and runtime teardown.
- If the target's adoption loop is gone (that thread is exiting), the handoff
  fails and the acceptor adopts the connection itself.

The invariant this buys: no thread keeps a new connection while another has
strictly fewer. Starting from a balanced state, concurrent arrivals keep
per-thread counts within one in the absence of intervening departures; a
reconnect storm degrades gracefully into round-robin. Disconnects can still
create skew because live connections are never migrated. Placement balances
connection count, not load; a heavy client and a light client still weigh the
same at accept time.

The adoption loop follows the accept loop's lifecycle: it polls the phase on
the same backstop interval and stops adopting once the phase stops accepting.
A handoff that arrives after that point is dropped, closing the socket and
releasing both slots, the same fate as a connection that raced listener
shutdown.

### Chunk Yield Experiment (opt-in)

By default a page-cache-resident batch executes every 16-command chunk without
returning `Pending`, so the reactor thread runs the whole batch before any other
connection on that thread runs. Three `[server]` settings, off by default, exist
to experiment with that behaviour; see
[docs/development/chunk-yield.md](../development/chunk-yield.md) for the
mechanics and the comparison matrix.

- `chunk_yield = true` yields to the executor between chunks once
  `chunk_yield_budget` commands (default 16) have executed since the task last
  suspended. A command or back-pressure flush that suspends resets the budget;
  the final chunk never yields before its flush; command timers start after the
  yield while `connection.pipeline_duration_seconds` includes the wait; reply
  order is unchanged. The yield joins the ready queue and does not by itself
  force a driver poll.
- `uring_event_interval` sets compio's executor event interval, the number of
  task polls per tick before the runtime services I/O (compio default 61 when
  unset), on every io_uring flag fallback path.

The environment variables `BRR_CHUNK_YIELD` (`0`/`1`), `BRR_CHUNK_YIELD_BUDGET`
and `BRR_URING_EVENT_INTERVAL` override the corresponding TOML values at startup,
so an A/B arm can be flipped without a config change. The settings are resolved
once into the shared server state before any data-plane thread is spawned. A
budget or interval of zero is rejected by the TOML parser, and an invalid env
value (including the removed values `2` and `3` for `BRR_CHUNK_YIELD`) fails
server start naming the variable; neither silently runs the baseline arm. Each
network thread logs the active settings when either departs from the default.

### Zero-Copy Send (opt-in)

Response flushes at or above `zerocopy_flush_threshold` (default 16 KiB) can be
sent with io_uring `SEND_ZC` straight from the response pages, skipping the copy
into the socket send buffer. Small responses always use an ordinary vectored
write regardless of the setting.

`zerocopy_enabled` is off by default. The kernel keeps the pages until it
issues a buffer-release notification, which for TCP fires only once the peer
has ACKed the data. The connection task awaits that release before it reads the
next pipeline batch, so every zero-copy flush costs that client a network round
trip of head-of-line blocking. The wait is bounded by the flush timeout. When
it follows the cycle's final flush it is excluded from
`connection.pipeline_duration_seconds`, so that metric understates the stall the
client observes; only a mid-batch back-pressure flush's release wait lands
inside the measured window. Enable it via
`[server].zerocopy_enabled = true` or `BRR_ZEROCOPY=1` only where a benchmark
shows the saved copy outweighs the added round trip; `BRR_ZEROCOPY=0` forces it
off and `BRR_ZEROCOPY_FLUSH_THRESHOLD` sweeps the threshold.

### Self-Refreshing Handles

The coordinator pushes opaque access refresh commands through runtime-neutral
SPSC channels after each reconciliation. A background task on each data-plane
worker awaits refresh commands and asks `brr-storage` to materialize the next
access facade on that worker's runtime. The storage-owned materializer diffs
by snapshot identifier, opens new engine handles only for changed keyspaces,
and preserves the previous handle and SCAN state when a per-keyspace open
fails. Connection tasks see the new facade on their next batch cycle
— zero overhead on the hot path.

### Drain and Cancellation Semantics

Data-plane shutdown is driven through `state.server_phase` (a `PhaseCell` with
notifications for lifecycle wakeups) rather than by relying on detached
connection tasks to be externally cancelled. The contract is enforced at the
accept loop and at command boundaries:

- When the phase reaches `Draining`, accept loops stop accepting new client
  connections and close their listeners. A connection that races with listener
  shutdown may be accepted and then closed immediately; it must not become a
  new long-lived connection.
- Existing **idle** connections remain parked in `read` while the phase is
  `Draining`. If the client sends another command, the server processes it
  under draining routing rules instead of closing solely because the phase
  changed.
- Existing **mid-batch** connections finish the current `join_all` batch
  and flush their responses. Subsequent commands on that same connection
  continue to run under draining routing rules until the client closes or the
  drain deadline expires.
- Key-routed local-shard data commands during `Draining` redirect away from
  the withdrawing process when the topology has a different online primary.
  Commands without a key-slot owner remain available; `CLUSTER` commands render
  shutdown-aware metadata while commands such as `PING`, `INFO`, and
  `BRR STATUS` keep their normal behavior.
- Once `phase >= ForceClose`, waiting for active connections ends even if
  connections remain, allowing runtime threads and the process to tear down.
  This is the escape hatch when the drain timeout expires.

Network read and write SQEs rely on compio's cancel-on-drop. When a
forced-shutdown wakeup or timeout arm of a `select!` wins, the in-flight
read/write future is simply dropped: compio submits an `ASYNC_CANCEL` for the
operation and the runtime retains ownership of the in-flight op — including its
buffer — until the kernel completes the cancellation. A dropped in-flight SQE
therefore never leaks its fd, nor frees a buffer the kernel may still be reading
or writing (even if the peer is blocked indefinitely). These branches tear the
connection down, so the buffer is not recovered for reuse; on the normal read
path, by contrast, compio hands the buffer back alongside the result via
`BufResult`.

### Per-Thread Read Concurrency Bound

Each uring thread owns a thread-local access read limiter with
`max_concurrent_reads_per_thread` permits (default 128). Every storage-access read
that may read blocks (GET, MGET, EXISTS, SCAN) acquires one permit through the
access facade before issuing I/O and releases it when the block read and value
extraction complete. The limiter is single-threaded by construction (each
worker owns its own via `Rc`), so it is implemented with plain counters and a
FIFO waker queue — no atomics on the per-read acquire/release path. Waiters
are served strictly in arrival order; a newcomer never takes a permit while
earlier requests are queued.

This bounds the number of concurrent storage-access reads per thread. The peak
memory cost per operation depends on whether compression is active:

- **Uncompressed:** `aligned_read_buffer + extracted_value ≈ 2 × block_size`
  (the aligned read buffer *is* the block; the value is a copy from within it).
- **Compressed:** `compressed_read_buffer + decompressed_block + extracted_value
  ≈ 3 × decompressed_block_size` (all three are briefly alive between value
  extraction and block drop).

The aggregate per-thread bound is therefore `permits × peak_per_operation`. With
the default of 128 permits and 64 KiB blocks: ~16 MiB (uncompressed) or ~24 MiB
(compressed) worst case.

Without this bound, a burst of many connections pipelining reads simultaneously
could allocate unbounded block buffers — for example, 200 connections × 8
concurrent reads × 64 KiB = 100+ MiB on one thread.

The semaphore also acts as a disk queue-depth knob: beyond ~128 concurrent reads
on a single NVMe device, additional submissions add queuing delay without
improving throughput. When a connection cannot acquire a permit it yields to the
compio executor, which continues processing completions from in-flight reads and
servicing other connections.

The default of 128 is set high enough that normal workloads should never
contend; it is a safety net against pathological bursts, not an active throttle.

### CPU Pinning

When `BRR_PIN_CPUS=1` is set and the process has ≥ 2 available CPUs, the
server computes a `ThreadingLayout` that:

- Reserves the last CPU in the affinity set for background work
  (reconciliation, downloads, manifest polling).
- Assigns one uring data-plane thread per remaining CPU, pinned 1:1 via
  `sched_setaffinity`.
- Pins the process control-plane Tokio runtime's worker and blocking-pool
  threads to the reserved CPU.

This reduces CPU competition between data-plane and control-plane work. Shared
storage, memory pressure, kernel work, and scheduling can still affect latency.

Available CPUs are determined by intersecting `sched_getaffinity(2)` with
the cgroup cpuset (v2 `cpuset.cpus.effective`, v1 `cpuset/cpuset.cpus`).
This correctly handles non-contiguous cpusets assigned by container runtimes
(e.g. `0-3,8-11`) where `sched_getaffinity` alone may return the host-wide
mask.

When pinning is off (default), the thread count equals the number of
available CPUs. `BRR_NUM_THREADS` overrides the thread count and disables
pinning regardless of `BRR_PIN_CPUS`.

The control-plane runtime defaults to 2 Tokio scheduler workers and a maximum
of 32 blocking-pool threads. Operators may override these with
`BRR_CONTROL_PLANE_WORKER_THREADS` and
`BRR_CONTROL_PLANE_MAX_BLOCKING_THREADS`; both settings remain on the
background CPU when pinning is enabled.

Because Linux threads inherit CPU and I/O priority, uring data-plane threads
are spawned through a normal-priority launcher thread that is created before
the control-plane runtime is deprioritized.

### Stall Watch

Every data-plane thread runs a heartbeat task on its own executor that stamps a
shared slot every 10 ms once the serve gate opens. A gap between two stamps
longer than the heartbeat interval plus `[server].stall_watch_threshold_ms`
(default 50 ms, `0` disables) means the thread's executor did not get to run a
due timer, whether because the thread was waiting for a CPU, running something
that did not yield, or blocked inside the kernel. The heartbeat checks every gap
itself and records `data_plane.stalls` and `data_plane.stall_duration_seconds`,
so those count every stall.

A watchdog thread — spawned through the normal-priority launcher and pinned to
the background CPU when pinning is on — reads the stamps every 10 ms to catch
stalls while they are still open, when the kernel can still say what the thread
is doing. It samples, so it catches a stall only if one of its checks lands
while the thread is late: stalls just over the threshold are caught some of the
time, and a stall that also freezes the watchdog can be missed entirely.
`data_plane.classified_stalls` counts the ones it catches.

The watchdog keeps a short history so it can account for the stall once the
thread recovers:

- Per thread, every 20 ms: `/proc/self/task/<tid>/schedstat` (time on a CPU and
  time runnable but waiting for one).
- Per core, every 100 ms: `/proc/stat` and `/proc/softirqs`.
- While a thread is stalled: its state from `/proc/self/task/<tid>/stat` each
  check, its `wchan` the first time it is not running, and, every 20 ms for the
  first 5 s, which of brr's own threads are runnable on its core.

When the stamp moves again it splits the stalled window into time on a CPU,
time waiting for one, and the rest, and labels the stall `cpu_wait`, `running`,
or `blocked` by the largest share. It logs one `data-plane thread stalled`
warning (at most 20 a minute; the rest are counted in the next line's
`suppressed`), records `data_plane.classified_stalls`, and adds the stalled
thread's core breakdown over the same window: user, system, irq, softirq, steal,
iowait and idle time plus the per-type softirq counts. Those core totals include
brr's own threads, such as the kernel's io_uring workers, which brr does not
pin; the list of brr threads seen runnable on the core separates brr competing
with itself from the rest of the node. The warning's `concurrent` is the most
threads stalled at once at any point during the stall. A stall still open after
5 s logs `data-plane thread still stalled` once.

The cost is one timer per thread every 10 ms and a few small procfs reads per
check on the background CPU; nothing on the request path changes.

## Custom RESP Implementation (Build vs. Buy)

brr implements its own RESP2/RESP3 parser and serializer in the `brr-protocol`
crate rather than depending on an external library such as `redis-protocol` or
the `redis` crate's built-in parser. This is a deliberate tradeoff.

### Why we built our own

1. **Zero-copy command parsing.** The `fast.rs` parser returns `&[u8]` slices
   borrowed directly from the input buffer. External libraries allocate owned
   `Bytes` or `Vec<u8>` for each parsed element. On a read-heavy cache server
   handling millions of GETs per second, avoiding one allocation per key per
   request is meaningful.

2. **Vectored I/O serialization.** `VectoredBuf` separates small RESP framing
   data from large value payloads so value `Bytes` are never copied — just
   refcount-bumped and passed to `writev`. No off-the-shelf RESP library offers
   this split. Without it, every GET response would memcpy the value into a
   contiguous output buffer.

3. **Server-oriented safety limits.** Pipeline depth caps, early rejection of
   oversized frames, read-buffer overflow detection, and slow-reader timeouts
   are woven into the protocol layer. An external library would provide parsing
   primitives and leave these concerns to the caller, adding an integration
   layer with its own bugs and overhead.

4. **Minimal RESP3 surface.** brr is a read-only cache, not a general-purpose
   Valkey. It only needs three RESP3 types beyond RESP2: null (`_`), map (`%`)
   and verbatim string (`=`), for missing-value replies, map-shaped replies
   such as `HELLO`, and the text replies of `INFO` and `CLUSTER NODES`. A full
   RESP3 library carries more types (double, bignum, set, push, attribute,
   etc.) that would be dead code here.

### What we give up

- **Spec completeness.** If brr ever needs additional RESP3 types (e.g., push
  notifications for client-side caching), those must be implemented manually.
- **Community maintenance.** Parser bugs and edge cases discovered in widely
  used libraries are fixed upstream; brr must find and fix its own. Fuzz testing
  of parsing, serialization, routing, and live connections partially mitigates this.
- **Onboarding cost.** Contributors must learn a custom protocol layer rather
  than a familiar crate API.

### When to reconsider

If brr grows write support, pub/sub, or client-side caching — features that
demand broad RESP3 type coverage and bidirectional protocol state — the cost of
maintaining a custom implementation rises. At that point, adopting an external
library and adapting the hot path (e.g., wrapping it with zero-copy extensions)
may be the better tradeoff.

## Metrics

The server records connection metrics and command-execution latency through the
shared [metrics infrastructure](./metrics.md):

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `connection.active` | Gauge | `thread` | Currently active client connections on one network thread, labeled by reactor index. A connection is counted on the thread that runs it for its whole life (connections never migrate once running). With `accept_balancing` on (the default) the per-thread values show the residual spread left by concurrent accepts and disconnect drift; with it off they expose the raw `SO_REUSEPORT` hash placement. Sum over `thread` for the pod total |
| `connection.accepted` | Counter | | Client connections accepted since startup |
| `connection.rejected` | Counter | | Connections rejected at the max-connections limit |
| `connection.handoff` | Counter | | Accepted connections handed to a less-loaded network thread by accept-time balancing (see *Connection Placement*); over `connection.accepted` it is the share the reuseport hash placed on a thread that was not the least loaded |
| `connection.flushes` | Counter | | Total response flushes (every socket write — the mid-batch back-pressure flush and the end-of-cycle flush, both regular and zero-copy paths) |
| `connection.read_cycles` | Counter | | Socket read cycles that carried at least one command — one per client pipeline batch seen by the server; `connection.flushes` over this is the average flushes per pipeline |
| `connection.commands_per_read` | Histogram | | Distribution of commands parsed per socket read — the client pipeline depth the server sees per read cycle |
| `connection.pipeline_duration_seconds` | Histogram | | Elapsed wall clock of one read cycle: from the socket read that delivered the pipeline batch's first byte to the final send completion accepting its last reply byte into the kernel. One sample per `connection.read_cycles`; a batch whose frame straddles several reads is timed from the read that opened it |
| `connection.zerocopy_flushes` | Counter | | Response flushes sent via io_uring zero-copy send (`SEND_ZC`); the subset of `connection.flushes` that crossed the zero-copy threshold |
| `connection.zerocopy_flush_bytes` | Counter | | Bytes transmitted via `SEND_ZC`; over `connection.zerocopy_flushes` gives the average zero-copy flush size |
| `connection.error` | Counter | `kind` | Client connection errors, by kind (`timeout`, `buffer_overflow`, `io`, `panic`) |
| `command.duration_seconds` | Histogram | `cmd` | Command execution latency, by command type |
| `data_plane.stalls` | Counter | | Network threads whose executor ran a due timer later than the stall threshold, counted by the stalled thread when it resumes; see *Stall Watch* |
| `data_plane.stall_duration_seconds` | Histogram | | Length of each stall |
| `data_plane.classified_stalls` | Counter | `cause` | Stalls the stall watch caught while they were open, by `cause` (`cpu_wait`, `running`, `blocked`) |

The pipeline duration ends at the same kernel-accept point for ordinary and
zero-copy writes. Zero-copy flushes capture this timestamp before awaiting buffer
release, which may wait for a peer TCP ACK. A partial zero-copy send uses the
completion of the ordinary write that sends its remaining bytes. If the last
response was sent by a mid-cycle back-pressure flush, that flush supplies the end
timestamp. The cycle is counted only after all flushes, including buffer-release
waits, succeed; errors and timeouts contribute no duration sample.

This is elapsed time for a batch, including all command chunks, parsing,
serialization, write back-pressure, waits for fragmented input, and any earlier
zero-copy buffer-release waits. `command.duration_seconds` samples individual
commands, so subtracting its averages or percentiles from the pipeline metrics
does not isolate overhead. That attribution requires execution timing over the
same batch. The pipeline metric does not measure peer receipt or TCP
acknowledgement of the final reply.

Per-command, per-keyspace *counts* (`command.count`) live in the storage-owned
access facade — see [KeyspaceStore](./keyspace-store.md#metrics).

## Related Documentation

- [TopologyManager](./topology-manager.md)
- [Coordinator](./coordinator.md)
- [HttpStatusServer](./http-status-server.md)
- [brr-sstdb](./sstdb.md)
