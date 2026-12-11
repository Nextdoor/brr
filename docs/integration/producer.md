# Producer Specification

This document specifies how data producers generate SST files and keyspace
manifests for brr.

## Overview

The producer is a Spark batch job that:

1. Reads source data (Delta Lake tables, Parquet, etc.)
2. Computes the Valkey hash slot for each key
3. Partitions data by slot group, not by runtime shard
4. Generates one sorted RocksDB SST file per slot group
5. Publishes one manifest per keyspace

The critical design point is that producer output is shard-agnostic. Runtime
topology assigns slot groups to shards later (by Maglev hashing).

```
Source Data (Delta Lake)
    ↓
Spark: partition by slot group, sort by key within each partition
    ↓
One SST per slot group: s3://bucket/data/keyspace/slot-group-{start}_{end}/{keyspace}-{version}.sst
    ↓
Manifest: s3://bucket/manifests/{keyspace}.json
```

## S3 Layout

The data directory structure can be in the same or a different bucket, with
arbitrary structure as long as brr can read the files. Suggested organization:
by keyspace, version, and slot group, retaining a limited number of versions.

```
s3://bucket/
  manifests/
    users.json
    products.json
    orders.json
  data/
    users/
      slot-group-00000_00255/
        users-v20240115.sst
      slot-group-00256_00511/
        users-v20240115.sst
    products/
      slot-group-00000_00255/
        products-v20240115.sst
      slot-group-00256_00511/
        products-v20240115.sst
```

brr discovers keyspaces by listing the configured `manifest_path` prefix. No
brr configuration change is needed when adding new keyspaces.

Discovery is non-recursive:

- Only `.json` objects directly under `manifest_path` are considered keyspace manifests
- Nested keys such as `manifest_path/subdir/ns.json` are ignored
- Point `manifest_path` at the exact prefix that contains keyspace manifest files

## Slot Groups

Slot groups are the producer-facing partitioning layer.

- `num_slot_groups` must be a power of two in `1..=16384`
- Default: `64`
- Canonical width: `16384 / num_slot_groups`
- Each slot group owns one contiguous canonical slot range

For `num_slot_groups = 64`, each slot group covers `256` slots:

- slot group 0: `0..255`
- slot group 1: `256..511`
- ...
- slot group 63: `16128..16383`

The manifest must describe slot groups as an ordered list of objects. It must
not use a map keyed by canonical range name.

For file and directory naming, producers should prefer a human-readable range
label derived from the slot-group boundaries, such as `00000_00255` or
`slot-group-00000_00255`. brr should not depend on this name for correctness,
but it makes manifests and object-store layouts easier to inspect.

## Per-Keyspace Manifest Format

Each keyspace has its own manifest file:

The following complete example uses two slot groups; configure runtime
`topology.num_slot_groups = 2` to load it. File paths and digests are illustrative.

```json
{
  "keyspace": "users",
  "version": "v20240115-001",
  "num_slot_groups": 2,
  "slot_groups": [
    {
      "start_slot": 0,
      "end_slot": 8191,
      "base": [
        {
          "path": "s3://bucket/data/users/slot-group-00000_08191/users-v20240115.sst",
          "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
          "size_bytes": 104857600
        }
      ]
    },
    {
      "start_slot": 8192,
      "end_slot": 16383,
      "base": [
        {
          "path": "s3://bucket/data/users/slot-group-08192_16383/users-v20240115.sst",
          "checksum": "sha256:fedcba0987654321fedcba0987654321fedcba0987654321fedcba0987654321",
          "size_bytes": 98765432
        }
      ]
    }
  ]
}
```

### Manifest Fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `keyspace` | string | Yes | Keyspace name; should match the filename |
| `version` | string | Yes | Manifest version identifier |
| `num_slot_groups` | integer | Yes | Fixed producer partition count; power of two in `1..=16384` |
| `slot_groups` | array | Yes | Ordered list of slot-group objects |
| `stale_after_secs` | integer | No | Seconds after the manifest is written by which the producer expects a newer one. brr only reports how far past it the manifest is (`keyspace.manifest_overdue_seconds`), so a dataset that stopped publishing can alert at its own cadence. A value that is not a non-negative integer is ignored with a warning, never rejected |
| `slot_groups[].start_slot` | integer | Yes | Inclusive canonical start slot |
| `slot_groups[].end_slot` | integer | Yes | Inclusive canonical end slot |
| `slot_groups[].base` | array | Yes | Snapshot SST files for this slot group; empty is allowed |
| `files[].path` | string | Yes | `s3://` or `file://` URL to the SST file |
| `files[].checksum` | string | Yes | `sha256:<64 hex chars>` |
| `files[].size_bytes` | integer | Yes | File size in bytes |

Validation rules:

- `slot_groups.len()` must equal `num_slot_groups`
- entries must be sorted by ascending `start_slot`
- slot-group coverage must be contiguous and complete across `0..16383`
- each range must match the canonical boundary implied by `num_slot_groups`
- no slots may be omitted or multiply assigned

`base` MAY be empty for a slot group. This represents a slot group that
currently has no SST data and is a valid manifest state.

Delta updates are no longer supported: BRR rejects manifests that carry a
non-empty `delta` array. An empty legacy `"delta": []` key is tolerated for
compatibility with older producers.

### Version String Requirements

- Non-empty
- The current parser enforces non-empty versions, not a 64-character or character-set limit
- Use path-safe alphanumeric names, hyphens (`-`), and underscores (`_`) when versions appear in producer output paths
- Recommended format: `v{YYYYMMDD}-{sequence}` such as `v20240115-001`

## Keyspace Lifecycle

### Adding a Keyspace

1. Generate SST files for all slot groups
2. Write the manifest file under the configured manifest prefix
3. brr discovers it on the next poll

### Updating a Keyspace

1. Generate new SST files with a new version
2. Update the manifest file with the new version and file paths
3. brr detects the change and downloads the new files it needs

### Removing a Keyspace

A keyspace is removed by deleting its manifest file:

1. Operator decides the keyspace should be removed
2. The manifest file is deleted from the manifest prefix
3. brr polls, sees the manifest is gone, and removes the keyspace locally
4. SST files can be deleted later after every node has processed the removal

Removal waits out a grace period: the keyspace keeps serving until its
manifest has been missing for `[reconciler] removal_grace_secs` (default 5
minutes), then every node removes it, whether or not it is still being read.
brr logs an error if it was read in the last 5 minutes. Check for readers
before deleting a manifest. Deleting more manifests at once than the
bulk-removal limit (by default 3, or 5% of a pod's keyspaces if that is
fewer) makes them wait `removal_bulk_grace_secs` (default 1 day) instead.
A poll that finds zero manifests is rejected as a whole, so wiping the
manifest prefix cannot delete every keyspace at once.

Legacy `{"keyspace": "...", "remove": true}` manifests are still accepted
and treated the same as a deleted manifest file.

## Hash Slot Computation

The producer MUST use identical hash-slot computation as brr. Any divergence causes keys to route to the wrong shard. The algorithm uses `CRC16(key) mod 16384` with hash tag support for co-locating related keys. See [Storage](/concepts/storage) for the full algorithm and hash tag rules.

The producer partitions by slot group, not by shard. At runtime, brr maps slot groups to shards (by Maglev hashing), so the same producer output can serve multiple shard counts without rewriting SST files — and a reshard moves far fewer slot groups than a contiguous re-cut would.

## SST File Generation

### Key Format

Keys are stored in SST files without the keyspace prefix, only the raw key
bytes:

```text
Stored key: {raw_key}
Routing key: {keyspace}:{raw_key}
```

Example: keyspace `users`, key `12345` is stored as `12345` and routed via the
hash of `users:12345`.

### Spark Integration

The producer has two Spark write modes:

| Mode | Input | Datasource | Use when |
|------|-------|------------|----------|
| General DataFrame writer | DataFrame with binary `key` and `value` columns | `format("brr")` | The input is an arbitrary key/value DataFrame and the producer should compute slot groups, repartition, and sort |
| Sorted-slice writer | Ordered source slice descriptors | `format("brr.from_sorted_slices")` | The input source can provide stable, already slot-grouped and key-sorted streams for each selected slice |

This section specifies the general DataFrame writer. The sorted-slice writer is
specified separately, including the first supported `deltaTable` adapter, in
[Producer Sorted-Slice Export](https://github.com/Nextdoor/brr/blob/main/docs/specs/producer-sorted-slice-export.md).

#### Required DataFrame Schema

The input DataFrame must contain these two columns; additional columns are ignored:

| Column | Type | Description |
|--------|------|-------------|
| `key` | `BinaryType` | Key bytes, stored as-is |
| `value` | `BinaryType` | Value bytes |

Both columns must be `BinaryType`. The producer does not serialize application
types for you.

#### Serialization Examples

```scala
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.BinaryType

val df = sourceDf.select(
  col("user_id").cast("string").cast(BinaryType).as("key"),
  to_json(struct("field1", "field2")).cast(BinaryType).as("value")
)
```

#### Producer API

```scala
import com.brr.producer.BrrWriter

val result = BrrWriter(spark)
  .keyspace("users")
  .version("v20240115-001")
  .numSlotGroups(64)
  .targetSstSize(256 * 1024 * 1024)
  .write(users_df, "s3a://bucket/brr/users/v20240115-001")

// Output structure: each SST is named by the SHA-256 of its (key, value)
// input stream, so the same input always produces the same filename.
// s3a://bucket/brr/users/v20240115-001/
//   slot-group-00000_00255/{sha256}.sst
//   slot-group-00256_00511/{sha256}.sst
//   ...
//   users.json
```

Result fields should include:

- `manifestPath`
- `fileCount`
- `totalBytes`
- `slotGroupCount`
- `summaryText`
- `slotGroupBreakdownText`
- `statsAndDiagnostics`
- `manifestInfo`

#### Spark DataSource API

```scala
users_df.write
  .format("brr")
  .option("keyspace", "users")
  .option("version", "v20240115-001")
  .option("numSlotGroups", "64")
  .option("targetSstSize", (256L * 1024L * 1024L).toString)
  .mode("overwrite")
  .save("s3a://bucket/brr/users/v20240115-001")
```

Required options:

- `keyspace`
- `version`

Supported optional options:

- `numSlotGroups`
- `targetSstSize`
- `targetRangePartitionBytes`
- `compression`
- `blockAlign` — `true` pads every data block to a block-size boundary
  (RocksDB's `block_align` table option) so a random block read on the serving
  side costs exactly one device page instead of straddling two. Only valid for
  uncompressed files: requires `compression` to be `none` (the default) and is
  incompatible with `compressionDictBytes`.
- `bloomFilter` — `false` omits bloom filters from the generated SSTs
  (default `true`: 10 bits/key, partitioned). The files are ~10 bits/key
  smaller and the serving side pins no filter memory, but every cold
  absent-key lookup pays a data-block read instead of being rejected in
  memory. Only appropriate for keyspaces whose lookups are almost exclusively
  present keys; keep filters for absent-key-heavy access patterns (e.g.
  `EXISTS` probing).
- `maxKeySize` — per-row key cap in bytes (default 1 MiB). Matches the
  serving side's `[storage].max_user_key_size`; raising one without the other
  produces data that reads later reject as oversize.
- `maxValueSize` — per-row value cap in bytes (default 5 MiB). The serving
  side's `[storage].max_value_size` defaults to 1 MiB, so set the two
  deliberately: a producer cap above the target cluster's serving-side
  `[storage].max_value_size` produces data that reads later reject as oversize.
- `compressionDictBytes`
- `dictTrainBytes`
- `dictBufferBytes` — per-Spark-task cap in bytes on the in-memory buffer RocksDB
  uses to gather dictionary-training samples while writing each SST (default 128
  MiB). Only takes effect when `compressionDictBytes > 0`. Without it,
  `SstFileWriter` buffers the entire uncompressed slot group and can OOM the
  executor. `0` disables the cap, restoring the legacy unbounded behavior.
- `compressValues` — `true` compresses individual values before they are
  written (default `false`).
  Each value whose raw size exceeds 90 bytes is compressed as a standalone
  zstd frame at level 15 and stored compressed only when the frame is strictly
  smaller than the raw value; smaller or incompressible values are stored raw.
  This is a client-side contract, not a storage-format change: the server
  returns stored bytes verbatim, so clients must recognize the zstd frame
  magic (`28 B5 2F FD`) and decompress.
  `maxValueSize` applies to the stored (possibly compressed) bytes, so a raw
  value over the cap that compresses under it is accepted; the flip side is
  that an oversize raw value is compressed before it is rejected. The content
  digest that names each SST hashes stored bytes, so filenames stay stable
  across reruns on the same runtime; upgrading the runtime's zstd library may
  change compressed bytes and therefore filenames. Level-15 zstd is CPU
  intensive (single-digit to low tens of MB/s per core), which is acceptable
  for a batch job but adds to write time. Combining it with block-level
  `compression` or `compressionDictBytes` is allowed but logs a warning, since
  block-compressing zstd frames wastes CPU. Do not enable it for sources whose
  values are already compressed upstream: the store-only-if-smaller rule keeps
  the data correct, but every value pays a wasted compression attempt.
- `resultView`

#### Internal Flow

1. Validate the DataFrame has `key` and `value` columns of `BinaryType`
2. Compute `routing_key = concat(keyspace, ":", key)`
3. Compute `hash_slot = crc16(routing_key) % 16384`
4. Compute `slot_group_id = floor(hash_slot / (16384 / num_slot_groups))`
5. Repartition by `slot_group_id` (all keys for a slot group land in one partition)
6. Within each partition, sort by `key` and write one SST file per slot group
7. Upload SST files
8. Compute SHA256 checksums
9. Build and publish the manifest

### File Size

Each slot group produces exactly one SST file. The file size depends on how
much data hashes to that slot group. With a uniform key distribution and 64
slot groups, each file is roughly `total_data_size / 64`.

## Checksum Computation

All checksums are SHA256, formatted as `sha256:<64 hex chars>`.

## Garbage Collection

Old SST files should be retained for a period after publishing new versions.

### Retention Policy

| Policy | Recommendation |
|--------|----------------|
| Version-based | Keep last 3 versions |
| Combined | Keep last 3 versions or 24 hours, whichever is longer |

### Cleanup Process

1. List all SST files in the data prefix
2. Identify retained manifests and version directories (SST filenames are content digests, not version strings)
3. Compare against current manifest versions
4. Delete files not referenced by recent versions

Do not delete files that may still be in use by brr nodes. Conservative
retention is safer than aggressive cleanup.

## Error Handling

### Producer Failures

| Failure | Handling |
|---------|----------|
| SST write fails | Retry the partition or fail the job |
| S3 upload fails | Retry with exponential backoff |
| Checksum computation fails | Fail the job |
| Manifest write fails | Retry or fail the job |

### Partial Failures

If some slot groups succeed but others fail:

- Do not publish the manifest
- Clean up partial uploads
- Retry the entire job

Invariant: the manifest is only published after all slot groups are
successfully written and uploaded.
