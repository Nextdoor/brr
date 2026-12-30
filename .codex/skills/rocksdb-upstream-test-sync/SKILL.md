---
name: rocksdb-upstream-test-sync
description: Use when updating `brr-sstfile` or `brr-sstdb` test coverage against upstream RocksDB C++ table/corruption tests, maintaining the tracked mapping in `docs/development/rocksdb-upstream-test-mapping.csv`, or deciding how a new upstream test should map to local deterministic, differential, rejection, or out-of-scope coverage.
---

# RocksDB Upstream Test Sync

Use this skill when the task is to keep our SST test surface aligned with a
tracked subset of upstream RocksDB tests.

The source of truth is:

- `docs/development/rocksdb-upstream-test-mapping.csv`
- `docs/development/rocksdb-upstream-test-mapping.md`
- `scripts/check-rocksdb-test-mapping.sh`

## Workflow

1. Start with the checker.

```bash
scripts/check-rocksdb-test-mapping.sh
```

That uses the repo's pinned RocksDB ref by default so the mapping stays
reproducible.

If you are intentionally syncing against a newer upstream revision:

```bash
scripts/check-rocksdb-test-mapping.sh --rocksdb-ref main
```

If the user has a local RocksDB checkout:

```bash
scripts/check-rocksdb-test-mapping.sh --rocksdb-dir /path/to/rocksdb
```

2. If the checker reports an unmapped upstream test:
   - inspect the specific upstream file and test
   - decide whether it is `covered`, `partial`, `gap`, or `n/a`
   - add or update the CSV row

3. If the test is in scope and currently a `gap`:
   - prefer deterministic local tests for format, corruption, and rejection
   - prefer differential/oracle tests for semantic equivalence with RocksDB
   - prefer exhaustive tiny-state tests for bounded layered semantics
   - do not add broad randomized coverage when a narrow deterministic case is enough

4. Validate both the local tests and the mapping:

```bash
scripts/check-rocksdb-test-mapping.sh
cargo test -p brr-sstfile ...
cargo test -p brr-sstdb ...
```

## Status Rules

- `covered`: we have a direct local counterpart that exercises the same behavior
- `partial`: we cover the area, but not the same exact edge or mechanism
- `gap`: in scope for `brr-sstfile` or `brr-sstdb`, but not yet covered locally
- `n/a`: upstream test is about DB internals, block cache policy, compaction,
  WAL/recovery, or another surface we intentionally do not implement

## Local Test Placement

- `crates/brr-sstfile/tests/proptest_differential.rs`
  Use for single-SST semantic oracle checks against RocksDB.

- `crates/brr-sstfile/tests/rejection.rs`
  Use for unsupported features and patched-fixture rejection cases.

- `crates/brr-sstfile/src/*.rs` unit tests
  Use for malformed block, bloom, footer, coding, and open-path error branches.

- `crates/brr-sstdb/tests/proptest_differential.rs`
  Use for layered semantic oracle checks and exhaustive tiny-state coverage.

- `crates/brr-sstdb/tests/integration.rs`
  Use for deterministic multi-file, corruption, overlap, tombstone, and scan edge cases.

- `crates/brr-sstdb/tests/rocksdb_differences.rs`
  Use for files that RocksDB and brr treat differently on purpose. Check both sides.

- `crates/brr-sstdb/tests/rocksdb_comparator.rs`
  The same, for a custom comparator. It runs without the leak check, because the rocksdb crate leaks the comparator.

- `crates/brr-sstdb/tests/compatibility.rs`
  Use for deterministic format/compression/checksum/index feature sweeps.

## Upstream Scope

Keep the tracked upstream set narrow and intentional. The current focus is:

- `table/block_based/block_based_table_reader_test.cc`
- `table/block_based/block_test.cc`
- `table/block_based/data_block_hash_index_test.cc`
- `table/block_based/full_filter_block_test.cc`
- `table/block_based/partitioned_filter_block_test.cc`
- `db/corruption_test.cc`
- selected suites from `table/table_test.cc`

Only add more upstream files when they materially exercise behavior we expose in
`brr-sstfile` or `brr-sstdb`. Prefer tracking specific suites inside a large
upstream file rather than importing the whole file's test surface.

## Update Rules

- When adding a new local counterpart, update the CSV in the same change.
- Keep `local_refs` precise: `path::function_name`.
- If a row becomes `covered`, ensure the referenced local test really exists and
  is not just “same area” coverage.
- If upstream renames a suite or test, update the CSV row instead of adding a duplicate.
- Do not track every upstream RocksDB test. Mark out-of-scope DB and cache tests as `n/a`.
