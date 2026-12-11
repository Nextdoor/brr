# HttpStatusServer

Exposes HTTP control-plane endpoints for liveness, startup, status, metrics,
and optional profiling.

## Purpose

HttpStatusServer gives operators a control-plane surface that is separate from
the RESP data plane. Health checks, readiness checks, status inspection, and
metrics scraping should not compete with client read traffic for BRR
connections.

## Responsibilities

- Expose liveness and startup probes for orchestration systems
- Publish an aggregate status snapshot for all keyspaces on the shard
- Serve Prometheus metrics when the Prometheus exporter is enabled
- Host optional profiling endpoints when the profiling feature is compiled in

## Tradeoffs and Constraints

- The HTTP server starts before the RESP data plane so operators can scrape
  metrics and inspect status while initial reconciliation is still blocked.
  Failure to bind the HTTP listener during startup is fatal: without the
  control-plane port, orchestration cannot observe readiness or liveness.
- `/startup` is driven by the local server phase. It returns `503` while
  `Starting`, returns `200` only while `Serving`, and flips back to `503`
  once shutdown begins (phase ≥ `Propagating`) so kube-proxy removes the pod
  from Service endpoints before BRR stops accepting new connections and
  drains existing ones. Later keyspace failures change `/status`, not
  `/startup` — see [`shard-server.md`](./shard-server.md) for the full
  sequence.
- `/health` only answers "is the HTTP server alive?" It does not answer "is the
  shard fully healthy?" A draining pod stays alive (and `/health` keeps
  returning 200) until drain completes; only `/startup` flips during
  shutdown.
- After BRR has entered `Serving`, an unexpected HTTP status server exit is
  treated as a control-plane failure, not a data-plane failure. The process logs
  the error and keeps serving BRR traffic until a normal shutdown signal
  arrives.

## Endpoints

### `GET /health`

- Returns `200 OK`
- Content type: `text/plain`
- Body: `OK`

This endpoint reports process liveness only.

### `GET /startup`

- Returns `200 OK` with body `OK` while the lifecycle phase is `Serving`
- Returns `503 Service Unavailable` with body `not ready (<phase>)` while the
  phase is `Starting`, `Propagating`, `Draining`, `ForceClose`, or `Done`
- Content type: `text/plain`

Reaching 200 means initial reconciliation has passed and the RESP data plane
is serving. A 503 during startup keeps orchestration from routing traffic
before the data plane is ready; a 503 during shutdown begins endpoint removal
before the BRR listener closes to new connections.

### `GET /status`

- Returns `200 OK`
- Content type: `application/json`

Response shape:

```json
{
  "status": "updating",
  "keyspace_count": 1,
  "counts": {
    "initializing": 0,
    "ready": 0,
    "updating": 1,
    "degraded": 0,
    "error": 0
  },
  "keyspaces": [
    {
      "name": "users",
      "status": "updating",
      "phase": "downloading",
      "consecutive_failures": 1,
      "last_update_success": "2026-03-06T12:00:00Z"
    }
  ]
}
```

Overall `status` values:

| Value | Meaning |
|-------|---------|
| `empty` | No keyspaces are present |
| `initializing` | Only initializing keyspaces exist and none are serving yet |
| `ready` | At least one keyspace is present and all are ready |
| `updating` | At least one keyspace is updating and none are degraded or errored |
| `degraded` | At least one keyspace is degraded and none are errored |
| `error` | At least one keyspace is in an error state |

Each keyspace entry always includes `name` and `status`, and may include:
- `phase`
- `activation` (progressive rollout: source/target versions, completed/total groups, elapsed seconds)
- `consecutive_failures`
- `last_update_success`
- `last_error`
- `last_error_ts`
- `last_error_version`

### `GET /metrics`

- Returns `200 OK` with Prometheus text when the Prometheus exporter is enabled
- Returns `404 Not Found` when the Prometheus exporter is not enabled

### Other Paths and Methods

- Unsupported methods or paths return `404 Not Found`

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| Before the first successful full reconciliation | `/health` returns 200, `/startup` returns 503, `/metrics` is available when Prometheus is enabled |
| HTTP status listener cannot bind during startup | Startup fails and the RESP data plane never starts |
| Startup is blocked because manifests are empty, invalid, or still failing | `/startup` returns 503 and `coordinator.up_to_date_age_seconds` continues to grow |
| Startup has completed and all keyspaces are ready | `/health` and `/startup` return 200, `/status` reports `ready` |
| HTTP status server exits unexpectedly after BRR is serving | The error is logged; BRR keeps serving until SIGINT or SIGTERM |
| Some keyspaces are updating after startup | `/startup` still returns 200, `/status` reports `updating` |
| At least one keyspace is degraded after startup | `/startup` still returns 200, `/status` reports `degraded` |
| At least one keyspace is in a fatal error state | `/startup` still returns 200, `/status` reports `error` |
| Server has received SIGTERM and entered `Propagating` (or any later phase) | `/startup` returns 503, `/health` still returns 200 |
| Prometheus exporter is disabled | `/metrics` returns 404 |
| Unknown path or non-GET probe request | Server returns 404 |

## Related Documentation

- [Coordinator](./coordinator.md)
- [Metrics](./metrics.md)
- [Profiling Endpoints](./profiling.md)
- [ShardServer](./shard-server.md)
