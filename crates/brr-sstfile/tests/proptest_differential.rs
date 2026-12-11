//! Property-based differential tests for single-file SST handling.
//!
//! These tests treat RocksDB as the oracle and compare it against the lower
//! level `brr-sstfile` surface instead of only exercising the higher-level
//! store wrapper in `brr-sstdb`.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::Path;

use brr_sstfile::{
    read_and_verify_block, Block, BlockHandle, EntrySizeLimits, Footer, GetResult, PreparedDict,
    SstReader, TokioBlockReader,
};
use proptest::prelude::*;
use rocksdb::{BlockBasedOptions, DBCompressionType, Direction, IteratorMode, Options};

type Entry = (Vec<u8>, Option<Vec<u8>>);

#[derive(Clone, Debug)]
struct SingleFileConfig {
    format_version: i32,
    compression: DBCompressionType,
    block_size: usize,
    index_block_restart_interval: i32,
    use_partitioned_index: bool,
    data_block_hash_index: bool,
}

struct OpenedSst {
    reader: TokioBlockReader,
    footer: Footer,
    prepared_dict: Option<PreparedDict>,
    data_blocks: Vec<(Vec<u8>, BlockHandle)>,
    has_tombstones: bool,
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

fn arb_entries() -> impl Strategy<Value = Vec<Entry>> {
    prop::collection::btree_map(
        arb_key(),
        prop::option::weighted(0.85, arb_value()),
        1..=128_usize,
    )
    .prop_map(|entries| entries.into_iter().collect())
}

fn single_file_config_strategy() -> impl Strategy<Value = SingleFileConfig> {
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
            )| SingleFileConfig {
                format_version,
                compression,
                block_size,
                index_block_restart_interval,
                use_partitioned_index,
                data_block_hash_index,
            },
        )
}

fn build_options(config: &SingleFileConfig) -> Options {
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

fn write_sst(path: &Path, config: &SingleFileConfig, entries: &[Entry]) {
    let options = build_options(config);
    let mut builder = brr_testutil::sst::SstBuilder::new(path, &options).unwrap();
    for (key, value) in entries {
        match value {
            Some(value) => builder.put(key, value).unwrap(),
            None => builder.delete(key).unwrap(),
        }
    }
    builder.finish().unwrap();
}

async fn open_sst(path: &Path) -> OpenedSst {
    let metadata_reader = TokioBlockReader::open(path).await.unwrap();
    let mut sst_reader = SstReader::open(metadata_reader).await.unwrap();
    let footer = sst_reader.footer().clone();
    let has_tombstones = sst_reader.has_tombstones();
    let prepared_dict = sst_reader.take_prepared_dict();
    let data_blocks = sst_reader.take_data_block_entries().unwrap();
    let reader = TokioBlockReader::open(path).await.unwrap();

    OpenedSst {
        reader,
        footer,
        prepared_dict,
        data_blocks,
        has_tombstones,
    }
}

fn resolve_data_block_handle(
    data_blocks: &[(Vec<u8>, BlockHandle)],
    key: &[u8],
) -> Option<BlockHandle> {
    let idx = data_blocks.partition_point(|(separator, _)| separator.as_slice() < key);
    data_blocks.get(idx).map(|(_, handle)| *handle)
}

async fn sstfile_get(opened: &OpenedSst, key: &[u8]) -> Option<Vec<u8>> {
    let handle = resolve_data_block_handle(&opened.data_blocks, key)?;
    let block_data = read_and_verify_block(
        &opened.reader,
        &opened.footer,
        handle,
        opened.prepared_dict.as_ref(),
        true,
    )
    .await
    .unwrap();
    let block = Block::new(block_data).unwrap();
    match block
        .get_with_context(key, &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Found(value) => Some(value.to_vec()),
        GetResult::Tombstone | GetResult::NotFound => None,
    }
}

async fn sstfile_scan(
    opened: &OpenedSst,
    start_key: &[u8],
    end_key: &[u8],
    limit: usize,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    if limit == 0 || start_key >= end_key {
        return Vec::new();
    }

    let start_idx = opened
        .data_blocks
        .partition_point(|(separator, _)| separator.as_slice() < start_key);
    if start_idx >= opened.data_blocks.len() {
        return Vec::new();
    }

    let mut results = Vec::new();
    for (separator, handle) in &opened.data_blocks[start_idx..] {
        let block_data = read_and_verify_block(
            &opened.reader,
            &opened.footer,
            *handle,
            opened.prepared_dict.as_ref(),
            true,
        )
        .await
        .unwrap();
        let block = Block::new(block_data).unwrap();
        for (key, result) in block
            .scan_entries(start_key, end_key, &EntrySizeLimits::unlimited())
            .unwrap()
        {
            if results.len() >= limit {
                return results;
            }
            if let GetResult::Found(value) = result {
                results.push((key, value.to_vec()));
            }
        }
        if results.len() >= limit || separator.as_slice() >= end_key {
            break;
        }
    }

    results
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

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

async fn run_single_file_differential(entries: Vec<Entry>, config: SingleFileConfig) {
    let dir = tempfile::tempdir().unwrap();
    let sst_path = dir.path().join("oracle.sst");
    let db_dir = dir.path().join("rocksdb");

    write_sst(&sst_path, &config, &entries);

    let mut rocks_options = Options::default();
    rocks_options.create_if_missing(true);
    let db = rocksdb::DB::open(&rocks_options, &db_dir).unwrap();
    let mut ingest_options = rocksdb::IngestExternalFileOptions::default();
    ingest_options.set_move_files(false);
    db.ingest_external_file_opts(&ingest_options, vec![sst_path.as_path()])
        .unwrap();

    let opened = open_sst(&sst_path).await;
    assert_eq!(
        opened.has_tombstones,
        entries.iter().any(|(_, value)| value.is_none())
    );
    assert!(
        !opened.data_blocks.is_empty(),
        "expected at least one data block for config {:?}",
        config
    );

    let keys: Vec<Vec<u8>> = entries.iter().map(|(key, _)| key.clone()).collect();
    let negatives = interesting_negative_keys(&keys);
    for key in keys.iter().chain(negatives.iter()) {
        let oracle = db.get(key).unwrap();
        let ours = sstfile_get(&opened, key).await;
        assert_eq!(
            oracle.as_deref(),
            ours.as_deref(),
            "single-file mismatch for key {} under {:?}",
            hex(key),
            config
        );
    }

    for (start_key, end_key, limit) in interesting_scan_requests(&keys, &negatives) {
        let oracle = oracle_scan(&db, &start_key, &end_key, limit);
        let ours = sstfile_scan(&opened, &start_key, &end_key, limit).await;
        assert_eq!(
            oracle,
            ours,
            "single-file scan mismatch for [{}, {}) limit={} under {:?}",
            hex(&start_key),
            hex(&end_key),
            limit,
            config
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 24,
        failure_persistence: None,
        ..Default::default()
    })]

    #[test]
    fn prop_single_file_matches_rocksdb(
        entries in arb_entries(),
        config in single_file_config_strategy()
    ) {
        run_on_tokio(run_single_file_differential(entries, config));
    }
}

#[test]
fn prop_regression_shared_prefix_and_tombstones() {
    let entries: Vec<Entry> = (0u8..=255)
        .map(|byte| {
            let mut key = vec![0xAA; 16];
            key.push(byte);
            let value = if byte % 11 == 0 {
                None
            } else {
                Some(vec![byte; (byte as usize % 64) + 1])
            };
            (key, value)
        })
        .collect();
    run_on_tokio(run_single_file_differential(
        entries,
        SingleFileConfig {
            format_version: 6,
            compression: DBCompressionType::Lz4,
            block_size: 512,
            index_block_restart_interval: 4,
            use_partitioned_index: true,
            data_block_hash_index: true,
        },
    ));
}

#[test]
fn prop_regression_null_bytes_and_large_values() {
    let mut entries = BTreeMap::new();
    entries.insert(vec![0x00], Some(vec![]));
    entries.insert(vec![0x00, 0x00], Some(vec![0xAB; 2048]));
    entries.insert(vec![0x00, 0xFF], None);
    entries.insert(vec![0x80], Some(vec![0x80; 97]));
    entries.insert(vec![0x80, 0x80], Some(vec![0xFE; 4096]));
    entries.insert(vec![0xFF], None);

    run_on_tokio(run_single_file_differential(
        entries.into_iter().collect(),
        SingleFileConfig {
            format_version: 7,
            compression: DBCompressionType::Zstd,
            block_size: 512,
            index_block_restart_interval: 4,
            use_partitioned_index: false,
            data_block_hash_index: true,
        },
    ));
}
