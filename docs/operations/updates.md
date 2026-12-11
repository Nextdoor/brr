# Updates

Brr maintains continuous availability during data updates. This document covers the operational aspects of updates: what to expect, how to monitor, and how to tune.

## What Happens During an Update

Brr polls the manifest directory with an S3 List API call (which returns up to 1,000 items and their e-tag) every `poll_interval_secs` (default 30s). Changed keyspace manifests are then processed serially:

1. New SST files are downloaded concurrently to a content-addressable store (files shared across versions are deduplicated via hard-links)
2. Each completed staging file is read back in a separate SHA-256 verification pass before insertion into the store
3. A new SST store is opened from the store files
4. By default, each worker adopts the complete new keyspace snapshot; opt-in progressive activation replaces one slot group at a time
5. After all workers acknowledge retirement of replaced readers, obsolete store files are collected and eligible keyspaces receive a paced, best-effort page-cache warm pass

Reads continue during updates. Download and activation work still consume resources, and newly replaced files may be cold, so latency and throughput can change. Progressive activation spreads cutover across slot groups; see [Consistency](../concepts/consistency.md) for its visibility semantics.

## Keyspace States

| Status | Meaning | Serving? |
|--------|---------|----------|
| Initializing | Loading initial data | No |
| Ready | Normal operation | Yes |
| Updating | Update in progress | Yes (current version during preparation; mixed groups during progressive activation) |
| Degraded | Repeated update failures | Yes, when a snapshot exists (stale or partially activated data) |
| Error | Fatal error | No |

## Monitoring Updates

Use the HTTP status endpoint (`GET /status`) to monitor update progress per keyspace, including current phase and error context. Download progress is exposed separately by the `brr_keyspace_update_files_*` and `brr_keyspace_update_bytes_*` metrics. The `BRR STATUS` command returns the same information.

See [HTTP Status Server Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/http-status-server.md) for endpoint details.

## Resource Considerations

### Memory During Updates

During a version swap, both old and new stores are briefly held simultaneously. See [Memory Management](memory.md) for details on page cache behavior during updates and sizing guidance.

### Disk During Updates

Updates temporarily require approximately 1x the dataset size in additional disk space while both old and new versions coexist. The content-addressable store deduplicates files shared between versions, so the actual overhead depends on how much data changed.

### Instance sizing

See [Deployment — Instance Selection](/operations/deployment#instance-selection) for recommended instance types. Key considerations for updates: ensure enough NVMe capacity for 2× the dataset during version swap, and enough memory for overlapping index/bloom overhead from both old and new versions.

## Related

- [Memory Management](memory.md) — Page cache model and sizing guidance
- [KeyspaceStore Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/keyspace-store.md) — Full update state machine internals
