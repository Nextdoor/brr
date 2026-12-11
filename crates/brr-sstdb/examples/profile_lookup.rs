//! Minimal profiling harness: performs N point lookups.
//! Run with: `cargo build --example profile_lookup -p brr-sstdb --release`
//! Then: `valgrind --tool=callgrind target/release/examples/profile_lookup`

use brr_sstdb::ReadOnlySstStore;

const NUM_KEYS: usize = 1_000;
const LOOKUPS: usize = 10_000;

fn main() {
    let dir = tempfile::tempdir().unwrap();
    let sst_path = dir.path().join("profile.sst");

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

    brr_testutil::uring::start(async {
        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        // Warm page cache
        for key in &keys {
            store.get(key).await.unwrap();
        }

        // Hot loop — this is what we profile
        for i in 0..LOOKUPS {
            let key = &keys[i % keys.len()];
            let _ = store.get(key).await.unwrap();
        }
    });
}
