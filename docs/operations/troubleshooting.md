# Troubleshooting

Common failure modes and debug checklist for brr deployments.

## Startup Issues

### Server won't start

1. **Config invalid** — Check logs for parse errors. brr crashes immediately on invalid config (fail fast).
2. **SST engine open fails** — Likely a disk, permissions, or file format issue. Verify `data_dir` is writable and SST files are valid.
3. **Manifest unreachable** — Server retries indefinitely but stays not-ready. Check S3 credentials, network, and `manifest_path` config.

### Startup probe timeout

The HTTP server starts during initial reconciliation, but `/startup` returns `503` until reconciliation completes and BRR serving can begin. For large datasets, the first download can take minutes. Increase the Kubernetes startup probe timeout accordingly, and use `/metrics` or `/status` while the probe is still failing to distinguish slow progress from a stalled reconciliation.

A keyspace that keeps failing to load, or that the reconciler holds back, keeps the pod unready only briefly: once a failing keyspace has kept failing for 2 minutes, the pod starts serving without it and keeps retrying, as long as the keyspaces it lacks are at most 3 and at most 5% of the manifest set (`[reconciler]` `startup_max_missing_*`). Check `keyspace.held_back_seconds` by `keyspace` and `reason` after a rollout to spot one, and see the WARN logged when initial reconciliation completes without it.

A pod that lacks more keyspaces than that stays unready and logs `Startup blocked` at WARN with the counts. That many failures usually share a cause, such as object-store credentials or availability, the network, or disk space, rather than the datasets themselves.

If those pods must serve anyway, for example when a stalled rollout leaves a shard short of replicas, set the emergency override `config.reconciler.startupIgnoreMissingLimit: true` (`brr.config.reconciler.startupIgnoreMissingLimit` in a wrapper chart; an Argo CD parameter override works). It changes only the ConfigMap, so no pod restarts. The kubelet updates the mounted config within a minute or two, and a stuck pod applies it at its next start: when its startup probe restarts it, or at once if you delete it (a deleted pod starts with an empty data volume and downloads everything again). Pods it lets through serve without the missing keyspaces, so remove the override once they load; left on, the next rollout can spread the gap to every pod.

## Runtime Issues

### Keyspace stuck in "updating"

Check `/status` endpoint for the update phase and any errors. Common causes:
- **Download failure** — S3 connectivity issue. Check download logs and `brr_keyspace_update_result{result="failure",reason="download_error"}`; `brr_connection_error` describes client connections.
- **Checksum mismatch** — Corrupt file in S3. Verify with `sha256sum` against manifest.
- **Ingestion failure** — Disk full or SST file format error. Check available disk space and logs.

### High latency

1. Check `brr_command_duration_seconds` p99 vs p999 — a large gap suggests occasional disk reads not served from page cache.
2. Compare cache hit rate vs disk read rate in metrics. High disk read ratios indicate the working set exceeds available memory — consider a larger instance or reducing dataset size per shard.
3. Check underlying disk performance (`iostat`, `nvme smart-log`). Degraded NVMe latency directly impacts tail latency for cache-miss reads.
4. Review [Memory Management](memory.md) sizing guidance.

### Data-plane stalls

A `data-plane thread stalled` warning means one network thread stopped serving
for `stall_ms`. Every client whose request needed that thread waited that long.
Read the fields in this order:

1. **`cause`** — what the thread did with the time:
   - `cpu_wait`: it was ready to run but did not get its CPU (`waited_ms`).
   - `running`: it was on its CPU (`ran_ms`). `system_ms` above `user_ms`
     means kernel work in the thread's own context — page faults
     (`minor_faults`, `major_faults`) or memory reclaim.
   - `blocked`: it was neither (`off_cpu_ms`) — asleep or waiting in the
     kernel. `states` counts what the watchdog saw each 10 ms (`D` is
     uninterruptible kernel wait) and `wchan` names the kernel function it
     waited in.
2. **`own_runnable`** — brr's own threads seen runnable on the stalled
   thread's core, with how many of the `own_scans` looks each was seen in. A
   name here means brr competed with itself for the core; `iou-wrk-<tid>` is an
   io_uring worker doing I/O for the network thread with that `tid`, and brr
   does not pin those.
3. **`core`** — what the thread's CPU did over the same window, including any
   brr threads from `own_runnable`. For a `cpu_wait` stall with `own_runnable`
   empty, the core's busy time that the thread did not get is the node's:
   `softirq` (with `NET_RX`/`NET_TX` counts) is network processing, `system` is
   kernel threads or another process, `steal` is the hypervisor.
4. **`concurrent`** — the most threads stalled at the same time during this
   stall. One thread points at its core; all of them at once points at
   something process-wide.

`brr_data_plane_stalls` counts every stall, recorded by the stalled thread
itself; `brr_data_plane_classified_stalls` counts the ones the watch caught, by
`cause`. Stalls missing from the second were either just over the threshold or
froze the watch too; several threads' worth at once with no warnings points at
something pod- or node-wide. Raise `[server].stall_watch_threshold_ms` if routine
stalls just above 50 ms are noise for a deployment, or set it to `0` to turn the
watch off.

### Connection rejected

`brr_connection_rejected` incrementing means `max_connections` limit reached. Either increase the limit or investigate why clients are holding connections open.

## Diagnostics

Use the `brr_keyspace_*` metrics to diagnose storage-related issues:

- **Keyspace count** — `brr_keyspace_count` shows how many keyspaces are loaded. More keyspaces = more pinned index/bloom overhead.

## Debug Checklist

- `GET /health` — Is the process alive?
- `GET /startup` — Did initial reconciliation complete?
- `GET /status` — What state is each keyspace in?
- `GET /metrics` — Are metrics flowing? Check connection and command counters.
- Check logs for `ERROR` or `WARN` entries with keyspace context.
