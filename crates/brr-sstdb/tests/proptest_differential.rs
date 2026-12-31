//! Property-based differential tests for the `brr-sstdb` store.
//!
//! Compared to the deterministic format sweep in `compatibility.rs`, these
//! tests vary:
//! - snapshot content
//! - multi-file sharding
//! - point lookups, `exists`, `multi_get`, `scan`, and `scan_positioned`
//! - difficult key/value byte patterns

use std::collections::BTreeSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use proptest::prelude::*;
use rocksdb::{BlockBasedOptions, DBCompressionType, Direction, IteratorMode, Options};

use brr_sstdb::{EngineScanCursor, EntrySizeLimits, ReadOnlySstStore, TokioStoreHandle};

type Entry = (Vec<u8>, Vec<u8>);

#[derive(Clone, Debug)]
struct SnapshotConfig {
    format_version: i32,
    compression: DBCompressionType,
    block_size: usize,
    index_block_restart_interval: i32,
    use_partitioned_index: bool,
    data_block_hash_index: bool,
}

#[derive(Clone, Debug)]
struct SnapshotScenario {
    config: SnapshotConfig,
    entries: Vec<Entry>,
    file_count: usize,
}

fn run_on_tokio<F>(future: F)
where
    F: Future<Output = ()>,
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(future);
}

fn arb_key() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        prop::collection::vec(any::<u8>(), 1..=32),
        (
            prop::collection::vec(any::<u8>(), 1..=8),
            prop::collection::vec(any::<u8>(), 1..=4)
        )
            .prop_map(|(mut prefix, suffix)| {
                prefix.resize(16, 0xAA);
                prefix.extend_from_slice(&suffix);
                prefix
            }),
        prop::collection::vec(
            prop_oneof![Just(0x00u8), Just(0xFFu8), 0x80u8..=0xFFu8],
            1..=24,
        ),
        any::<u64>().prop_map(|n| n.to_be_bytes().to_vec()),
    ]
}

fn arb_value() -> impl Strategy<Value = Vec<u8>> {
    prop_oneof![
        prop::collection::vec(any::<u8>(), 0..=32),
        prop::collection::vec(any::<u8>(), 33..=256),
        prop::collection::vec(any::<u8>(), 257..=4096),
    ]
}

fn snapshot_config_strategy() -> impl Strategy<Value = SnapshotConfig> {
    (
        prop_oneof![Just(5_i32), Just(6_i32), Just(7_i32)],
        prop_oneof![
            Just(DBCompressionType::None),
            Just(DBCompressionType::Snappy),
            Just(DBCompressionType::Lz4),
            Just(DBCompressionType::Zstd),
        ],
        prop_oneof![Just(512_usize), Just(4096_usize), Just(16384_usize)],
        prop_oneof![Just(1_i32), Just(4_i32), Just(16_i32)],
        any::<bool>(),
        any::<bool>(),
    )
        .prop_map(
            |(
                format_version,
                compression,
                block_size,
                index_block_restart_interval,
                use_partitioned_index,
                data_block_hash_index,
            )| SnapshotConfig {
                format_version,
                compression,
                block_size,
                index_block_restart_interval,
                use_partitioned_index,
                data_block_hash_index,
            },
        )
}

fn arb_scenario() -> impl Strategy<Value = SnapshotScenario> {
    prop::collection::btree_set(arb_key(), 1..=96_usize).prop_flat_map(|keys| {
        let keys: Vec<Vec<u8>> = keys.into_iter().collect();
        let key_count = keys.len();
        (
            Just(keys),
            prop::collection::vec(arb_value(), key_count),
            snapshot_config_strategy(),
            any::<u8>(),
        )
            .prop_map(|(keys, values, config, files_raw)| {
                let entries: Vec<Entry> = keys.into_iter().zip(values).collect();
                let file_count = 1 + (files_raw as usize % 3);
                SnapshotScenario {
                    config,
                    entries,
                    file_count,
                }
            })
    })
}

fn build_options(config: &SnapshotConfig) -> Options {
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_format_version(config.format_version);
    block_options.set_block_size(config.block_size);
    block_options.set_index_block_restart_interval(config.index_block_restart_interval);
    block_options.set_bloom_filter(10.0, false);
    if config.use_partitioned_index {
        block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_options.set_partition_filters(true);
        block_options.set_metadata_block_size(4096);
    } else {
        block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    }
    if config.data_block_hash_index {
        block_options.set_data_block_index_type(rocksdb::DataBlockIndexType::BinaryAndHash);
        block_options.set_data_block_hash_ratio(0.75);
    }
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(config.compression);
    options
}

fn write_sst(path: &Path, config: &SnapshotConfig, entries: &[Entry]) {
    let options = build_options(config);
    let mut builder = brr_testutil::sst::SstBuilder::new(path, &options).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
}

fn shard_entries(entries: &[Entry], file_count: usize) -> Vec<Vec<Entry>> {
    if entries.is_empty() || file_count == 0 {
        return Vec::new();
    }

    // `SharedIndex::build` assumes files are non-overlapping and sortable by
    // max key. Keep each shard as a contiguous key range so the generated
    // multi-file layouts stay inside that contract.
    let shard_len = entries.len().div_ceil(file_count);
    entries
        .chunks(shard_len.max(1))
        .map(<[(Vec<u8>, Vec<u8>)]>::to_vec)
        .collect()
}

fn write_snapshot_files(
    dir: &Path,
    config: &SnapshotConfig,
    entries: &[Entry],
    file_count: usize,
) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for (idx, shard) in shard_entries(entries, file_count).into_iter().enumerate() {
        let path = dir.join(format!("snapshot_{idx}.sst"));
        write_sst(&path, config, &shard);
        paths.push(path);
    }
    paths
}

fn interesting_negative_keys(keys: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let key_set: BTreeSet<Vec<u8>> = keys.iter().cloned().collect();
    let mut candidates = vec![
        Vec::new(),
        vec![0x00],
        vec![0xFF],
        vec![0x00; 16],
        vec![0xFF; 16],
    ];

    for anchor in [keys.first(), keys.get(keys.len() / 2), keys.last()]
        .into_iter()
        .flatten()
    {
        let mut appended = anchor.clone();
        appended.push(0x00);
        candidates.push(appended);

        if !anchor.is_empty() {
            let mut flipped = anchor.clone();
            let last = flipped.len() - 1;
            flipped[last] ^= 0x55;
            candidates.push(flipped);
            candidates.push(anchor[..anchor.len() - 1].to_vec());
        }
    }

    candidates.sort();
    candidates.dedup();
    candidates
        .into_iter()
        .filter(|candidate| !key_set.contains(candidate))
        .collect()
}

fn interesting_multi_get_batches(keys: &[Vec<u8>]) -> Vec<Vec<Vec<u8>>> {
    if keys.is_empty() {
        return Vec::new();
    }

    let mut batches = vec![
        keys.iter().take(24).cloned().collect::<Vec<_>>(),
        keys.iter().rev().take(24).cloned().collect::<Vec<_>>(),
        keys.iter().step_by(2).take(24).cloned().collect::<Vec<_>>(),
    ];

    let mut duplicated = vec![keys[0].clone(), keys[0].clone()];
    if keys.len() > 1 {
        duplicated.push(keys[1].clone());
    }
    if let Some(last) = keys.last() {
        duplicated.push(last.clone());
        duplicated.push(last.clone());
    }
    batches.push(duplicated);

    batches
        .into_iter()
        .filter(|batch| !batch.is_empty())
        .collect()
}

fn interesting_scan_requests(
    keys: &[Vec<u8>],
    negatives: &[Vec<u8>],
) -> Vec<(Vec<u8>, Vec<u8>, usize)> {
    let mut bounds = vec![
        Vec::new(),
        vec![0x00],
        vec![0xFF],
        vec![0x00; 8],
        vec![0xFF; 8],
    ];
    if let Some(first) = keys.first() {
        bounds.push(first.clone());
    }
    if !keys.is_empty() {
        bounds.push(keys[keys.len() / 2].clone());
    }
    if let Some(last) = keys.last() {
        bounds.push(last.clone());
    }
    bounds.extend(negatives.iter().take(4).cloned());
    bounds.sort();
    bounds.dedup();

    let mut requests = Vec::new();
    if let (Some(first), Some(last)) = (bounds.first(), bounds.last()) {
        requests.push((first.clone(), last.clone(), usize::MAX));
        requests.push((first.clone(), last.clone(), 0));
        requests.push((first.clone(), last.clone(), 1));
        requests.push((first.clone(), last.clone(), 7));
    }
    for idx in 0..bounds.len().saturating_sub(1).min(5) {
        requests.push((bounds[idx].clone(), bounds[idx + 1].clone(), usize::MAX));
    }
    if bounds.len() >= 3 {
        requests.push((bounds[1].clone(), bounds[bounds.len() - 1].clone(), 3));
        requests.push((bounds[1].clone(), bounds[1].clone(), usize::MAX));
    }
    requests
}

fn oracle_scan(
    db: &rocksdb::DB,
    start_key: &[u8],
    end_key: &[u8],
    limit: usize,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    if limit == 0 || start_key >= end_key {
        return Vec::new();
    }

    let mut results = Vec::new();
    for item in db.iterator(IteratorMode::From(start_key, Direction::Forward)) {
        let (key, value) = item.unwrap();
        if key.as_ref() >= end_key {
            break;
        }
        results.push((key.to_vec(), value.to_vec()));
        if results.len() >= limit {
            break;
        }
    }
    results
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

async fn run_snapshot_differential(scenario: SnapshotScenario) {
    let dir = tempfile::tempdir().unwrap();
    let paths = write_snapshot_files(
        dir.path(),
        &scenario.config,
        &scenario.entries,
        scenario.file_count,
    );

    let db_dir = dir.path().join("oracle");
    let mut rocks_options = Options::default();
    rocks_options.create_if_missing(true);
    let db = rocksdb::DB::open(&rocks_options, &db_dir).unwrap();
    let mut ingest_options = rocksdb::IngestExternalFileOptions::default();
    ingest_options.set_move_files(false);
    for path in &paths {
        db.ingest_external_file_opts(&ingest_options, vec![path.as_path()])
            .unwrap();
    }

    let store =
        ReadOnlySstStore::open(&paths, false, true, false, true, EntrySizeLimits::default())
            .await
            .unwrap();
    let handle = TokioStoreHandle::open(Arc::new(store)).await.unwrap();

    let mut keys: Vec<Vec<u8>> = scenario
        .entries
        .iter()
        .map(|(key, _)| key.clone())
        .collect();
    keys.sort();
    keys.dedup();
    let negatives = interesting_negative_keys(&keys);
    let query_keys: Vec<Vec<u8>> = keys
        .iter()
        .cloned()
        .chain(negatives.iter().cloned())
        .collect();

    for key in &query_keys {
        let oracle = db.get(key).unwrap();
        let ours = handle.get(key).await.unwrap().map(|value| value.to_vec());
        assert_eq!(
            oracle.as_deref(),
            ours.as_deref(),
            "get mismatch for key {} under {:?}",
            hex(key),
            scenario
        );
        assert_eq!(
            oracle.is_some(),
            handle.exists(key).await.unwrap(),
            "exists mismatch for key {} under {:?}",
            hex(key),
            scenario
        );
    }

    for batch in interesting_multi_get_batches(&query_keys) {
        let key_refs: Vec<&[u8]> = batch.iter().map(Vec::as_slice).collect();
        let oracle = batch
            .iter()
            .map(|key| db.get(key).unwrap())
            .collect::<Vec<_>>();
        let ours = handle
            .multi_get(&key_refs)
            .await
            .unwrap()
            .into_iter()
            .map(|value| value.map(|value| value.to_vec()))
            .collect::<Vec<_>>();
        assert_eq!(
            oracle
                .iter()
                .map(|value| value.as_deref())
                .collect::<Vec<_>>(),
            ours.iter()
                .map(|value| value.as_deref())
                .collect::<Vec<_>>(),
            "multi_get mismatch under {:?}",
            scenario
        );
    }

    for (start_key, end_key, limit) in interesting_scan_requests(&keys, &negatives) {
        let oracle = oracle_scan(&db, &start_key, &end_key, limit);
        let ours: Vec<(Vec<u8>, Vec<u8>)> = handle
            .scan(&start_key, &end_key, limit)
            .await
            .unwrap()
            .into_iter()
            .map(|(key, value)| (key, value.to_vec()))
            .collect();
        assert_eq!(
            oracle,
            ours,
            "scan mismatch for [{}, {}) limit={} under {:?}",
            hex(&start_key),
            hex(&end_key),
            limit,
            scenario
        );
    }

    let oracle: Vec<Vec<u8>> = db
        .iterator(IteratorMode::Start)
        .map(|item| item.unwrap().0.to_vec())
        .collect();
    for limit in [1, 3, 10_000] {
        let mut cursor = EngineScanCursor::START;
        let mut pages = oracle.chunks(limit);
        // An empty snapshot still gets one call, which must end the scan.
        loop {
            let page = handle.scan_positioned(cursor, limit).await.unwrap();
            // `limit` is not a hard cap: a page grows past it when a block holds
            // more entries than the cursor has positions for. No block here is
            // that large, so each page is exactly the next `limit` keys.
            let expected = pages.next().unwrap_or_default();
            assert_eq!(
                expected, page.keys,
                "scan_positioned mismatch with limit={limit} under {scenario:?}"
            );
            assert_eq!(
                pages.len() == 0,
                page.next.is_none(),
                "scan_positioned must end with the last key, limit={limit} under {scenario:?}"
            );
            let Some(next) = page.next else { break };
            // The server keeps a cursor as a number between calls.
            cursor = EngineScanCursor::from_raw(next.to_raw());
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 20,
        failure_persistence: None,
        ..Default::default()
    })]

    #[test]
    fn prop_snapshot_store_matches_rocksdb(scenario in arb_scenario()) {
        run_on_tokio(run_snapshot_differential(scenario));
    }
}

const TINY_KEYS: [&[u8]; 4] = [b"a", b"aa", b"ab", b"b"];

fn tiny_value(key: &[u8]) -> Vec<u8> {
    [b"snap-".as_slice(), key].concat()
}

fn run_exhaustive_tiny_snapshot_store(max_file_count: usize) {
    let config = SnapshotConfig {
        format_version: 7,
        compression: DBCompressionType::None,
        block_size: 512,
        index_block_restart_interval: 4,
        use_partitioned_index: true,
        data_block_hash_index: true,
    };

    let mut scenario_count = 0usize;
    // Every present/absent combination of the tiny key set.
    for encoded in 1..(1usize << TINY_KEYS.len()) {
        let entries: Vec<Entry> = TINY_KEYS
            .iter()
            .enumerate()
            .filter(|(idx, _)| encoded & (1 << idx) != 0)
            .map(|(_, key)| (key.to_vec(), tiny_value(key)))
            .collect();

        for file_count in 1..=entries.len().min(max_file_count) {
            scenario_count += 1;
            run_on_tokio(run_snapshot_differential(SnapshotScenario {
                config: config.clone(),
                entries: entries.clone(),
                file_count,
            }));
        }
    }

    eprintln!("exhaustively checked {scenario_count} tiny snapshot scenarios");
}

#[test]
fn exhaustive_tiny_snapshot_store_matches_rocksdb() {
    run_exhaustive_tiny_snapshot_store(1);
}

#[test]
#[ignore = "expensive multi-file exhaustive differential sweep"]
fn exhaustive_tiny_multifile_snapshot_store_matches_rocksdb() {
    run_exhaustive_tiny_snapshot_store(2);
}

/// A snapshot without files answers like an empty RocksDB: every lookup
/// misses and the first positioned scan call ends the scan.
#[test]
fn empty_snapshot_store_matches_rocksdb() {
    run_on_tokio(run_snapshot_differential(SnapshotScenario {
        config: SnapshotConfig {
            format_version: 7,
            compression: DBCompressionType::None,
            block_size: 512,
            index_block_restart_interval: 4,
            use_partitioned_index: false,
            data_block_hash_index: false,
        },
        entries: Vec::new(),
        file_count: 0,
    }));
}

#[test]
fn prop_regression_interleaved_files() {
    let entries: Vec<Entry> = (0u8..=63)
        .map(|byte| {
            let mut key = b"prefix-".to_vec();
            key.push(byte);
            (key, vec![byte; (byte as usize % 17) + 1])
        })
        .collect();

    run_on_tokio(run_snapshot_differential(SnapshotScenario {
        config: SnapshotConfig {
            format_version: 6,
            compression: DBCompressionType::Lz4,
            block_size: 512,
            index_block_restart_interval: 4,
            use_partitioned_index: true,
            data_block_hash_index: true,
        },
        entries,
        file_count: 3,
    }));
}

#[test]
fn prop_regression_binary_keys() {
    let entries = vec![
        (vec![0x00], vec![0x10]),
        (vec![0x00, 0x01], vec![0x11; 33]),
        (vec![0x00, 0x02], vec![0x20; 17]),
        (vec![0x80], vec![0x12; 128]),
        (vec![0xFF], vec![0x13; 9]),
        (vec![0xFF, 0xFF], vec![0x22; 2048]),
    ];

    run_on_tokio(run_snapshot_differential(SnapshotScenario {
        config: SnapshotConfig {
            format_version: 7,
            compression: DBCompressionType::Zstd,
            block_size: 512,
            index_block_restart_interval: 4,
            use_partitioned_index: false,
            data_block_hash_index: true,
        },
        entries,
        file_count: 2,
    }));
}
