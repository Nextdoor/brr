# Producer Sorted-Slice Export Specification

## Purpose

`brr.from_sorted_slices` is an optimized BRR producer datasource for building a
snapshot from already-sorted source slices.

Its motivation is to skip Spark's shuffle and full sort when the input is
already partitioned by slot group and sorted by key, making accumulation exports
materially more efficient.

The datasource is for accumulation-style exports where each key may appear in
multiple selected slices and the newest selected slice must win. It preserves
the existing BRR snapshot output format: SST files grouped by slot group plus a
keyspace manifest.

The k-way merge is source-agnostic. It requires a source adapter that can expose
a stable snapshot of sorted `(key, value)` streams by slice and slot group. The
first supported adapter is `deltaTable`, which consumes Delta tables by table
identifier. That adapter must not list storage directories manually and must not
read physical Parquet files outside the Delta table abstraction.

## Terms

- **Source**: A readable collection of serialized BRR key/value rows.
- **Slice**: One caller-selected subset of the source. Slice descriptors
  are ordered newest-to-oldest by their position in `inputSlices.slices`.
- **Slice selector**: A source-specific map of field names to literal values
  that identifies a slice. For a Delta table source, these are partition-column
  filters. For example:
  `{"region": "us-east", "version": "20260607"}`.
- **Slice index**: The zero-based position derived from `inputSlices.slices`.
  Index `0` is newest, index `1` is next newest, and so on. This is an internal
  producer value, not a public slice-plan field.
- **Slot group**: BRR's fixed producer partition. `slot_group_id` is an integer
  in `[0, num_slot_groups)`.

## Source Contract

The optimized datasource requires a BRR-owned sorted-slice layout:

1. The source is addressed by a supported `inputSlices.sourceType`.
2. The source provides `slot_group_id INT`, `key BINARY`, and `value BINARY`.
3. The caller supplies an ordered list of slice descriptors, newest first. Each
   descriptor has `partitionValues`. The producer derives the internal slice
   index from `inputSlices.slices` position.
4. `partitionValues` keys must be valid selector fields for the source adapter.
5. Each selected slice has one ordered stream per non-empty slot group.
6. Rows inside each selected slice/slot-group stream are sorted by BRR bytewise key
   order.
7. If a selected slice contains duplicate non-null keys within the same slot
   group, those rows must be consecutive by sorted-key order. The last
   duplicate row in that slice stream wins. If duplicate rows for a key do not
   all have the same value, the export logs an error diagnostic and continues.
8. `slot_group_id` values must match
   `BrrWriter.computeSlotGroupId(keyspace, num_slot_groups, key)`. The
   implementation may choose full validation or sampled validation, but
   misrouted rows are invalid producer input.

Missing streams for a selected slice/slot group are allowed and mean the slice
has no rows for that slot group. Empty slot groups still appear in the output
manifest with empty file lists.

The first `deltaTable` adapter maps each selected slice/slot group stream to one
Delta data file. If a selected slice/slot group resolves to more than one data
file, the datasource must fail during planning. It must not choose an arbitrary
file. The error should include the source identity, source snapshot identifier
when available, slice index, `partitionValues`, slot group id, file count, and
example file paths.

If a selected slice/slot group is not ordered by key, the export must fail and
must not publish a manifest. The error should include the source identity,
source snapshot identifier when available, slice index, `partitionValues`, slot
group id, and a key preview.

## Input Slices

The caller passes the source adapter config and selected slices as JSON in the
`inputSlices` writer option. Example:

```json
{
  "sourceType": "deltaTable",
  "sourceTable": "catalog.schema.keyspace_slices",
  "slices": [
    {
      "partitionValues": {
        "region": "us-east",
        "version": "20260607"
      }
    },
    {
      "partitionValues": {
        "region": "us-east",
        "version": "20260606"
      }
    }
  ]
}
```

The datasource treats each `partitionValues` map as an opaque source-specific
selector. It does not interpret names such as `region` or `version` beyond
validating them with the selected source adapter. The `slices` array order is
the freshness contract.

`deltaTable` is the first supported `sourceType`. It requires `sourceTable`,
addressed by table identifier, and interprets `partitionValues` as Delta
partition-column filters.

The producer should parse `inputSlices` into a strongly typed JVM model before
planning:

```scala
case class InputSlices(
  sourceType: String,
  sourceTable: String,
  slices: Seq[InputSlice]
)
case class InputSlice(partitionValues: Map[String, String])
```

Invalid JSON, an unsupported `sourceType`, an empty `sourceTable` for
`deltaTable`, an empty `slices` array, or missing `partitionValues` should fail
before writing any SSTs.

## Spark API

The primary Spark datasource name is `brr.from_sorted_slices`:

```python
input_slices = {
    "sourceType": "deltaTable",
    "sourceTable": "catalog.schema.keyspace_slices",
    "slices": [
        {"partitionValues": {"region": "us-east", "version": "20260607"}},
        {"partitionValues": {"region": "us-east", "version": "20260606"}},
    ],
}

(
    spark.createDataFrame([(1,)], "control INT")
    .write.format("brr.from_sorted_slices")
    .option("inputSlices", json.dumps(input_slices))
    .option("keyspace", "user_profiles")
    .option("version", "20260607")
    .option("numSlotGroups", "64")
    .option("manifestCopyPath", "s3://bucket/latest")
    .option("compression", "lz4")
    .option("compressionDictBytes", "65536")
    .mode("overwrite")
    .save("s3://bucket/data/user_profiles/20260607")
)
```

The control DataFrame exists only to use Spark's DataFrameWriter API. It does
not contain BRR key/value rows or slice rows. The datasource opens the configured
source itself on the server-side JVM.

`inputSlices` remains a writer option because the datasource needs the complete,
ordered input plan during driver-side planning, before it builds one export task
per slot group. The `version` writer option is the output BRR manifest version.
The remaining writer options (`compression`, `compressionDictBytes`,
`compressValues`, `maxValueSize`, ...) carry the same meaning as for the `brr`
datasource; in particular `compressValues` applies the same per-value zstd
transform to merged slice values, so it must not be enabled when the slice
tables already store compressed values.

The provider class must register the short name `brr.from_sorted_slices` through
`DataSourceRegister.shortName` and
`META-INF/services/org.apache.spark.sql.sources.DataSourceRegister`.

Scala convenience API:

```scala
val slices = Seq(
  DeltaSlice(
    partitionValues = Map("region" -> "us-east", "version" -> "20260607")
  ),
  DeltaSlice(
    partitionValues = Map("region" -> "us-east", "version" -> "20260606")
  )
)

BrrWriter(spark)
  .keyspace("user_profiles")
  .version("20260607")
  .numSlotGroups(64)
  .compression("lz4")
  .dictionaryCompression(65536, 0)
  .manifestCopyPath("s3://bucket/latest")
  .writeFromSortedSlices(
    table = "catalog.schema.keyspace_slices",
    slices = slices,
    outputPath = "s3://bucket/data/user_profiles/20260607"
  )
```

The existing `format("brr")` datasource remains the general writer for arbitrary
key/value DataFrames. `brr.from_sorted_slices` is a separate contract for sorted
source slices.

## Execution

Driver planning:

1. Resolve the configured source adapter from `inputSlices.sourceType`.
2. Capture one source snapshot for the export when the adapter supports
   snapshots.
3. Validate source schema, selector fields, and the input slice plan.
4. Resolve selected `(slice, slot_group_id)` inputs through source metadata.
5. Build one export task per slot group. Each task receives the source identity,
   source snapshot id, slot group id, ordered slice descriptors, writer config,
   and output path.

Executor task:

1. Open the captured source snapshot.
2. For the assigned slot group, create one ordered row iterator per selected
   slice.
3. Merge those iterators with a bounded-memory priority queue.
4. Stream merged `(key, value)` rows directly into `SstPartitionWriter`.
5. Record `FileInfo` for driver-side manifest commit.

Driver commit:

1. Collect recorded `FileInfo` values from slot-group tasks.
2. Build the manifest with `ManifestBuilder`.
3. Write `outputPath/{keyspace}.json`.
4. Copy the manifest to `manifestCopyPath/{keyspace}.json` when configured.
5. Publish the same `WriteResult` shape as the existing datasource.

## Source Access

Source adapters must read row data through APIs that preserve the source's
snapshot and table semantics. The `deltaTable` adapter must use Delta-aware APIs
so Delta protocol features are honored. It may inspect Delta file metadata for
planning and validation, but it must not bypass Delta by reading Parquet files
directly.

The `deltaTable` adapter resolves `inputSlices.sourceTable` through Spark table
metadata before opening the Delta snapshot. The caller must have the normal table
metadata and read permissions required by the Spark catalog; failures at this
stage must happen before deleting or writing any output data.

The optimized path also requires stable row order when reading one selected
slice/slot-group stream. If a source adapter cannot provide that stream, the
datasource must fail before writing any SSTs.

## Merge Semantics

For one slot group, each selected slice is a sorted iterator of non-null
`(key, value)` rows. The datasource maintains a min-heap ordered by:

1. `key` using BRR/RocksDB bytewise ordering.
2. Derived slice index, where a lower index means a newer slice.

When multiple slice heads have the same key, the lowest slice index wins and older
values are discarded. The winning `(key, value)` is emitted once.

Each slice iterator validates non-decreasing keys. Equal keys inside one
selected slice are coalesced before the k-way merge, with the last value in
that slice stream winning. Duplicate rows with different values log an error
diagnostic with source identity, slice index, `partitionValues`, slot group id,
and key preview, but do not fail the export. Decreasing keys inside one
selected slice fail the export with source identity, slice index,
`partitionValues`, slot group id, and key preview.

Merge memory is `O(selected_slices)`. Runtime is
`O(total_rows * log(selected_slices))`.

## Failure Semantics

`brr.from_sorted_slices` must fail before publishing a manifest when it sees:

- Unsupported source protocol features.
- Missing required columns.
- Invalid slice descriptors.
- Missing or non-partition `partitionValues` keys.
- Source adapter cannot provide one ordered stream for a selected slice/slot
  group.
- Out-of-order keys within a selected slice/slot group.
- Slot-group routing mismatches.
- SST write or upload failures.

The datasource must not silently switch to `format("brr")` or any shuffle-based
path. Failed partial outputs must not publish a manifest.

## Result And Diagnostics

The optimized datasource should publish the same `WriteResult` shape as the
general producer writer. See the
[Producer Specification](../integration/producer.md#producer-api) for the
stable result fields.

Validation failures should include the diagnostic context described in this spec
and must follow the producer failure invariant: do not publish a manifest unless
all slot groups are successfully written and uploaded.

## Tests

Producer tests must cover:

- K-way merge emits all unique keys in sorted order.
- Newest slice wins when the same key appears in multiple slices.
- Empty slices and empty slot groups are allowed.
- Same-slice duplicate keys are coalesced with the last value winning, and
  different duplicate values are logged without failing.
- Out-of-order slice input is rejected.
- Null-key and null-value behavior matches existing writer behavior.
- Byte comparator matches RocksDB bytewise ordering, including bytes with the
  high bit set.
- Optimized export output matches the existing `format("brr")` writer for
  randomized multi-slice inputs.
- Manifest output preserves empty slot groups and file metadata.
- Layout validation rejects `deltaTable` inputs with multiple files per selected
  slice/slot group, with a diagnostic that identifies the slice and slot group.
