//! Point-lookup benchmarks for brr-sstfile.
//!
//! Measures the hot path: cache-hit lookups and negative lookups.
//! Each iteration spawns a uring runtime since ReadOnlySstStore is !Send.
//!
//! Run with: `cargo bench -p brr-sstfile`

use brr_sstdb::ReadOnlySstStore;
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};

const NUM_KEYS: usize = 10_000;

/// Build an SST file and return (dir, sst_path, keys).
fn build_fixture() -> (tempfile::TempDir, std::path::PathBuf, Vec<Vec<u8>>) {
    let dir = tempfile::tempdir().unwrap();
    let sst_path = dir.path().join("bench.sst");

    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(4096);
    opts.set_block_based_table_factory(&block_opts);

    let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
    let mut keys = Vec::with_capacity(NUM_KEYS);
    for i in 0..NUM_KEYS {
        let key = format!("k{i:08}").into_bytes();
        let value = format!("v{i:08}-{}", "x".repeat(i % 50 + 1)).into_bytes();
        builder.put(&key, &value).unwrap();
        keys.push(key);
    }
    builder.finish().unwrap();

    (dir, sst_path, keys)
}

fn bench_point_lookup(c: &mut Criterion) {
    let (_dir, sst_path, keys) = build_fixture();

    // Warm the page cache
    brr_testutil::uring::start(async {
        let store = ReadOnlySstStore::open_with_handle(std::slice::from_ref(&sst_path), true, true)
            .await
            .unwrap();
        for key in &keys {
            store.get(key).await.unwrap();
        }
    });

    let mut group = c.benchmark_group("point_lookup");

    // ── Sequential keys ───────────────────────────────────────────────
    {
        let sst_path = sst_path.clone();
        let keys = keys.clone();
        let mut idx = 0;
        group.bench_function("cache_hit_sequential", |b| {
            b.iter(|| {
                let key = keys[idx % keys.len()].clone();
                idx += 1;
                brr_testutil::uring::start(async {
                    let store = ReadOnlySstStore::open_with_handle(
                        std::slice::from_ref(&sst_path),
                        true,
                        true,
                    )
                    .await
                    .unwrap();
                    black_box(store.get(&key).await.unwrap())
                })
            });
        });
    }

    // ── Fixed key (hottest path) ──────────────────────────────────────
    {
        let sst_path = sst_path.clone();
        let key = keys[NUM_KEYS / 2].clone();
        group.bench_function("cache_hit_single_key", |b| {
            b.iter(|| {
                brr_testutil::uring::start(async {
                    let store = ReadOnlySstStore::open_with_handle(
                        std::slice::from_ref(&sst_path),
                        true,
                        true,
                    )
                    .await
                    .unwrap();
                    black_box(store.get(&key).await.unwrap())
                })
            });
        });
    }

    // ── Negative lookup (key doesn't exist) ───────────────────────────
    {
        let sst_path = sst_path.clone();
        group.bench_function("negative_lookup", |b| {
            b.iter(|| {
                brr_testutil::uring::start(async {
                    let store = ReadOnlySstStore::open_with_handle(
                        std::slice::from_ref(&sst_path),
                        true,
                        true,
                    )
                    .await
                    .unwrap();
                    black_box(store.get(b"zzzzzzzz_missing").await.unwrap())
                })
            });
        });
    }

    group.finish();
}

fn bench_throughput(c: &mut Criterion) {
    let (_dir, sst_path, keys) = build_fixture();

    // Warm the page cache
    brr_testutil::uring::start(async {
        let store = ReadOnlySstStore::open_with_handle(std::slice::from_ref(&sst_path), true, true)
            .await
            .unwrap();
        for key in &keys {
            store.get(key).await.unwrap();
        }
    });

    let mut group = c.benchmark_group("throughput");

    for batch_size in [10, 100, 1000] {
        group.throughput(criterion::Throughput::Elements(batch_size as u64));
        let sst_path = sst_path.clone();
        let keys = keys.clone();
        group.bench_with_input(
            BenchmarkId::new("batch_get", batch_size),
            &batch_size,
            |b, &n| {
                b.iter(|| {
                    brr_testutil::uring::start(async {
                        let store = ReadOnlySstStore::open_with_handle(
                            std::slice::from_ref(&sst_path),
                            true,
                            true,
                        )
                        .await
                        .unwrap();
                        for i in 0..n {
                            let key = &keys[i * (NUM_KEYS / n)];
                            black_box(store.get(key).await.unwrap());
                        }
                    });
                });
            },
        );
    }

    group.finish();
}

criterion_group!(benches, bench_point_lookup, bench_throughput);
criterion_main!(benches);
