## RocksDB Upstream Test Mapping

This repo does not try to mirror RocksDB's entire C++ test suite.

Instead, we track the upstream tests that are closest to `brr-sstfile` and
`brr-sstdb` semantics, then map each upstream case to one of:

- `covered`: we have a direct local counterpart
- `partial`: we cover the same area, but not as precisely
- `gap`: in scope, but not yet covered locally
- `n/a`: outside the surface area we intentionally support

The mapping lives in:

- [`rocksdb-upstream-test-mapping.csv`](rocksdb-upstream-test-mapping.csv)

The checker script is:

- [`scripts/check-rocksdb-test-mapping.sh`](https://github.com/Nextdoor/brr/blob/main/scripts/check-rocksdb-test-mapping.sh)

Run it against the pinned RocksDB commit used by this repo
(`3f51c0a185cd5bf43e7056c8f8010d7375346272`):

```bash
scripts/check-rocksdb-test-mapping.sh
```

To intentionally sync against a newer upstream ref:

```bash
scripts/check-rocksdb-test-mapping.sh --rocksdb-ref main
```

Or against a local RocksDB checkout:

```bash
scripts/check-rocksdb-test-mapping.sh --rocksdb-dir /path/to/rocksdb
```

The script verifies:

- every tracked upstream test still exists
- every local counterpart reference still exists
- every test in each tracked upstream suite has a mapping row

The tracked upstream subset currently includes:

- `table/block_based/block_based_table_reader_test.cc`
- `table/block_based/block_test.cc`
- `table/block_based/data_block_hash_index_test.cc`
- `table/block_based/full_filter_block_test.cc`
- `table/block_based/partitioned_filter_block_test.cc`
- `db/corruption_test.cc`
- selected suites from `table/table_test.cc`

When we add coverage locally, update the CSV row rather than only editing this
doc. That keeps the mapping machine-checkable.
