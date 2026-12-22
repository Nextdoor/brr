# Integration Tests

End-to-end test suite that validates BRR cluster behavior by starting real `brr-server` processes, ingesting data from S3, and asserting correctness via RESP.

## Purpose

Integration tests catch problems that unit tests cannot: manifest polling, S3 downloads, SST snapshot opening, MOVED redirects, and multi-shard coordination. The suite runs the same test code against two backends (bare-metal subprocesses and Kubernetes) so that both local development and production-like deployments are covered.

## Responsibilities

- **Cluster lifecycle:** Start and stop BRR processes (or K8s pods) with correct configs
- **Data generation:** Produce deterministic test datasets with `brr-testgen`
- **S3 integration:** Upload manifests and data files to MinIO
- **Assertions:** Verify key/value correctness, cluster topology, MOVED redirects, failure recovery

## Architecture

The suite is the `brr-integration-tests` crate: a harness library in `src/` and one test binary per scenario group in `tests/`.

```
crates/brr-integration-tests/
├── src/
│   ├── lib.rs            # Backend selection, TestEnv (per-test environment)
│   ├── cluster.rs        # Shard, Cluster, MOVED handling, polling helpers
│   ├── config.rs         # TopologySpec, brr-server TOML config
│   ├── data.rs           # brr-testgen wrapper, TestData, GenOpts
│   ├── s3.rs             # MinIO container, bucket creation, S3 sync
│   ├── bare.rs           # Bare-metal startup (configs, subprocesses)
│   ├── ports.rs          # Loopback ports leased across test processes
│   └── k8s.rs            # K8s startup (kind, Helm, readiness waits)
└── tests/
    ├── basic_query.rs    # GET, MGET, EXISTS, PING, full slot coverage
    ├── cluster.rs        # CLUSTER SLOTS, NODES, KEYSLOT, MOVED redirects
    ├── data_update.rs    # Manifest version transitions (v1→v2, rapid updates)
    ├── keyspace.rs       # Keyspace addition and removal
    ├── slot_groups.rs    # Non-default slot-group counts, SCAN across groups
    ├── resp3.rs          # RESP3 clients: HELLO, reply shapes, MOVED, cluster client
    └── shard_failure.rs  # Blast radius, recovery, K8s failover
tests/integration/chart/  # Umbrella Helm chart (BRR + MinIO) for the K8s backend
```

## Dependencies

| Component | Usage |
|-----------|-------|
| `brr-server` | Binary under test, started as subprocess or K8s pod |
| `brr-testgen` | Library that generates deterministic SSTs, manifests, and the expected key/value pairs |
| MinIO | S3-compatible object store (Docker container or K8s pod) |
| Docker | Runs MinIO for the bare backend (via `testcontainers`) and hosts `kind` |
| `cargo-nextest` | Runs each test in its own process, in parallel |
| `kind` + Helm + `kubectl` | K8s backend only: local cluster and chart deployment |

All tools come from the Nix dev shell; Docker must be running.

## Backends

`BRR_IT_BACKEND` selects the backend: `bare` (default) or `k8s`.

### Bare-metal

Starts `brr-server` as local subprocesses with a static topology. Each node gets its own config, data directory, `brr.log`, and two loopback ports (RESP and status). Each test starts its own MinIO container, so tests never share S3 state and can run fully in parallel.

Ports are leased from 20000-29999, below the kernel's ephemeral range and Kubernetes NodePorts. A node holds an exclusive lock on `/tmp/brr-it-ports-<uid>/<port>.lock` for each of its ports until its cluster is dropped, including while it is killed and restarted, so parallel tests (and parallel runs from other checkouts) never share a port. This matters because `brr` binds its RESP port with `SO_REUSEPORT`: two nodes on one port would both start, and the kernel would split connections between them. As a second check, `run_cluster()` samples connections to each shard's primary at startup and fails if `process_id` in `INFO server` is not the process it started.

The server binary is `$BRR_BINARY` if set, otherwise the most recently built of `target/{release,debug}/brr`.

Fast startup (~5s), used for local development and the primary CI path.

### Kubernetes

Deploys BRR via the umbrella chart into a `kind` cluster using a locally built `brr:test` image. MinIO runs as a K8s pod. Tests reach each shard through a NodePort; brr advertises pod IPs, which the harness maps back to shards by listing the pods. Supports replica testing (StatefulSet failover, pod recreation, readiness probes).

Each test process takes an exclusive file lock on one of `BRR_IT_K8S_CLUSTERS` kind clusters (default 1, named `brr-integration-<n>`), so tests on different clusters run in parallel while tests sharing a cluster wait their turn. The first test to use a cluster creates it, loads the images, and installs the chart. Later tests reuse it until the `brr:test` image ID changes, which triggers a reload.

Slower startup (~60s), validates production-like topology discovery and pod lifecycle. Tests that only make sense on Kubernetes (`k8s_*`) return immediately on the bare backend.

## Key Abstractions

### TopologySpec

Describes the desired cluster layout:

- `TopologySpec::single()`: 1 shard covering all 16384 slots
- `TopologySpec::balanced(n)`: N shards with the server's slot-group assignment
- `.with_replicas(r)` and `.with_slot_groups(g)` adjust replicas per shard and the slot-group count

### TestEnv

Per-test bundle of backend, S3 bucket, and working directory. `generate()` writes a keyspace into the data directory, `upload()` mirrors that directory to S3, and `run_cluster()` starts a cluster and waits until every shard reports `cluster_state:ok`. The cluster stops when it is dropped.

### Cluster

Owns the shards and a node map from advertised `host:port` to shard, used to follow MOVED redirects and to resolve `CLUSTER SLOTS` primaries. On Kubernetes, pod IPs are looked up with `kubectl` and remembered until an unknown one appears. `get()`/`exists()` try each shard and follow MOVED. Polling helpers (`wait_for_key`, `wait_for_value`, `wait_for_shard_alive`, `wait_for_keyspace_ready`, ...) print `CLUSTER INFO`, `BRR STATUS`, and recent shard logs on timeout. `classify_keys_by_shard()` reads key ownership from the live cluster rather than recomputing the server's assignment.

### TestData

Output from `brr-testgen`: the data directory, keyspace name, and expected key/value pairs sorted by key.

## Running Tests

Every test is marked `#[ignore]` so `cargo test --workspace` and the pre-push gate skip it; run the suite explicitly with `--run-ignored only`.

```bash
# Prerequisites: Docker running, and the server built
direnv exec . cargo build --release -p brr-server

# Bare-metal (fast, no Docker image needed for BRR itself)
BRR_NUM_THREADS=1 direnv exec . cargo nextest run -p brr-integration-tests --run-ignored only

# A single test or group
BRR_NUM_THREADS=1 direnv exec . cargo nextest run -p brr-integration-tests --run-ignored only -E 'test(moved_redirect)'

# Kubernetes (requires the Docker image tagged brr:test)
docker build -t brr:test .
BRR_IT_BACKEND=k8s direnv exec . cargo nextest run -p brr-integration-tests --run-ignored only --test-threads 1
```

`BRR_IT_PROTOCOL` picks the RESP version the harness's client connections negotiate: `resp2` (default) or `resp3`. With `resp3` every connection opens with `HELLO 3`, and the helpers that read text replies (`cluster_info`, `cluster_nodes`) require a `txt` verbatim string rather than accepting any string, so the whole suite runs as a RESP3 client would. `tests/resp3.rs` picks its protocol explicitly and checks what a RESP3 client sees: the HELLO map and client ID, map-shaped CLUSTER SHARDS, CLUSTER SLOTS node metadata and COMMAND DOCS, verbatim text replies, reads through MOVED, and the `redis` crate's cluster client routing reads on RESP3 (bare only, since k8s advertises pod addresses the test process cannot reach).

```bash
BRR_IT_PROTOCOL=resp3 BRR_NUM_THREADS=1 direnv exec . cargo nextest run -p brr-integration-tests --run-ignored only -E 'not test(/^k8s_/) and not binary(resp3)'
```

`BRR_NUM_THREADS` is forwarded to every bare `brr-server` process. `1` keeps a parallel run from oversubscribing the machine and disables CPU pinning. Generated data, node configs, and `brr.log` files land under `$BRR_IT_WORK_DIR` (default `$TMPDIR/brr-it`) in one `<test>-<pid>` directory per test, and are kept after the run.

CI runs the bare backend first (one test per CPU, `k8s_*` filtered out), then the bare backend again with `BRR_IT_PROTOCOL=resp3`, then Kubernetes with two kind clusters (`BRR_IT_K8S_CLUSTERS=2`, `--test-threads 2`). All three run in one job with a 45-minute timeout and use the `integration` nextest profile, which writes JUnit reports.

## Test Data Flow

```
brr-testgen          S3 (MinIO)              brr-server
    │                      │                      │
    │  generate files      │                      │
    ├─────────────────►    │                      │
    │  (manifests + SSTs)  │                      │
    │                      │                      │
    │          rewrite URLs & sync                 │
    │          ────────────►                       │
    │                      │                      │
    │                      │   poll manifest_path  │
    │                      ◄──────────────────────┤
    │                      │                      │
    │                      │   download SSTs       │
    │                      ◄──────────────────────┤
    │                      │                      │
    │                      │          ingest & serve
    │                      │                      │
    test asserts via RESP ──────────────►
```

1. `brr-testgen` writes manifests and SST files to the test's data directory with `file://` URLs
2. `S3Store::upload()` rewrites `file://` to `s3://` and mirrors the directory to `s3://<bucket>/data/`: data files first, then manifests, then deletion of objects that no longer exist locally
3. `brr-server` polls the manifest URL, downloads SSTs, opens immutable SST snapshots
4. Tests assert correctness via Valkey GET/MGET/EXISTS/SCAN commands

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| Single-shard GET/MGET/EXISTS | Returns correct values for all generated keys |
| CLUSTER SLOTS | All 16384 slots covered; advertised primaries (pod IPs on K8s) match the shards |
| CLUSTER NODES | Exactly one `myself,master` entry, with the node's own `ip:port@0` address, followed by its DNS name on K8s |
| CLUSTER KEYSLOT | CRC16 hash matches Valkey specification |
| Multi-shard GET with MOVED | Client follows redirect to correct shard |
| Non-default slot-group counts (4, 128) | GET/EXISTS/SCAN return the full dataset; every shard owns keys |
| Manifest version update (v1→v2) | New keys appear, cluster converges |
| Rapid updates (v1→v2→v3) | Cluster converges on the latest version |
| Keyspace hot-add | Second keyspace serves data alongside first |
| Keyspace removal | Keyspace removed once its manifest has been gone for the grace period |
| Kill one shard in 3-shard cluster | Other shards continue serving; bare answers MOVED for the dead shard's slots, K8s answers CLUSTERDOWN |
| Restart killed shard | Re-ingests from S3, resumes serving |
| K8s pod deletion | StatefulSet recreates pod, shard recovers |
| K8s primary pod killed (3×3) | A replica is promoted; keys stay reachable |
| K8s replica pod killed (3×3) | Primary unchanged; replica dropped from CLUSTER SLOTS |

## Valkey Golden Replies

The integration suite checks that brr behaves correctly. It does not check
that brr's replies are the bytes a Valkey client expects. That is the job of
the golden test, `replies_match_recorded_valkey` in
`crates/brr-server/src/resp_protocol_server/tests/valkey_golden.rs`, which
runs in the ordinary unit suite and needs neither Valkey nor Docker.

`crates/brr-server/testdata/valkey/<version>/` holds the raw replies that
real Valkey sent to the command scripts in `SCRIPTS`, on RESP2 and after
`HELLO 3`, plus the node ID, IP, port and version it ran with
(`server.txt`). The test sends brr the same scripts and compares the parsed
replies with a strict RESP3 reader: frame types at every level, map keys and
their order, array lengths, every value, error text, and the line layout of
INFO-style text. Each server's own node ID, address, version and client ID
are masked, only where a reply reports them and only when they are that
server's values; SCAN pages are compared regardless of key order; and the few INFO values
that differ between any two processes (uptime, process ID) are compared by
shape, all others exactly. The module doc of `valkey_golden.rs` lists each of these and why.
Differences brr keeps on purpose, or that have an open issue, are listed in
`DIVERGENCES`; anything else fails the test, and so does a listed difference
that no longer occurs. Every occurrence those entries excuse (version,
script, protocol, command, path) is also pinned in
`crates/brr-server/testdata/valkey/excused.txt`, so a difference that goes
away on one version or protocol, or a new one a broad entry would hide, fails
too. After an intended change, rewrite that file and review its diff:

```bash
BRR_VALKEY_GOLDEN_BLESS=1 cargo nextest run -p brr-server replies_match_recorded_valkey
```

A script also says how the server advertises itself while it runs: by IP (the
default), by IP with a hostname announced, or by hostname. The recorder sets
Valkey's `cluster-announce-hostname` and `cluster-preferred-endpoint-type` to
match before each script, and the golden test sets up brr's topology the same
way.

To record again, after adding a script or a Valkey release:

```bash
./scripts/record-valkey-golden.sh                       # every pinned image
./scripts/record-valkey-golden.sh valkey/valkey:9.2.2   # one image
```

The script starts each image in Docker as a single-node cluster owning every
slot, in the availability zone brr's golden state also uses, and runs the
ignored `record_valkey_golden` test against it (it needs Docker and
cargo-nextest). The test loads `TEST_ENTRIES`, records the replies, and
writes the exact commands and dataset next to them; the golden test refuses
recordings whose commands or dataset no longer match, so editing a script
means re-recording. The script talks to Valkey only through `docker exec` on
the container it started. The recorder reaches the container at its own
bridge-network address rather than a host port, so it needs Linux, and every
connection it makes checks the server's run ID before sending anything, so
its `FLUSHALL` cannot reach any other Valkey. Images are pinned to exact
versions in the script, since a recording names the release it came from.
Review the diff of the recordings like code: it changes what brr is held to.
A new or re-recorded version usually changes where differences occur, so
then run the `BRR_VALKEY_GOLDEN_BLESS=1` command above and review the diff
of `excused.txt` too.

What it does not cover: replies that need more than one node or a failed
shard (`MOVED`, `CLUSTERDOWN`, replicas in the CLUSTER replies). Those stay
with the integration suite.

## Related Documentation

- [ShardServer Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/shard-server.md) — The server process under test
- [Coordinator Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/coordinator.md) — Manifest polling and reconciliation
- [TopologyManager Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/topology-manager.md) — Cluster topology and CLUSTER commands
