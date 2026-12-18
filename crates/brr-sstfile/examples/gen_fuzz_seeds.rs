//! Generates a seed corpus for the `brr-sstfile` fuzz targets.
//!
//! The SST and block parsers reject anything without the exact table magic
//! number / a well-formed block trailer, so a coverage-guided fuzzer starting
//! from an empty corpus essentially never reaches the deep parsing code. This
//! tool writes *real* artifacts — produced by RocksDB and re-extracted with the
//! crate's own reader — into `fuzz/seeds/<target>/`, giving libFuzzer valid
//! starting points to mutate.
//!
//! Run from anywhere in the workspace:
//!
//! ```sh
//! cargo run -p brr-sstfile --example gen_fuzz_seeds
//! # Write to a separate directory when adding seeds without regenerating old files:
//! cargo run -p brr-sstfile --example gen_fuzz_seeds -- /tmp/sst-seeds
//! ```
//!
//! Re-run after changing the file format or the targets, and commit the output.
//! RocksDB embeds the generating host and a random session id in each SST's
//! properties block, so even untouched seeds show a spurious byte-level diff
//! after a re-run — commit only the seeds your change actually affects and
//! `git checkout` the rest.
//!
//! Two committed seed families come from `brr-testgen --block-align` instead
//! of this tool (the typed rocksdb crate cannot set block_align, so this tool
//! cannot rebuild them): `block_index/aligned_none_*.bin` (real aligned-table
//! index blocks, 0x00 selector) and `sst_open/aligned_v6_none_flat.sst` (a
//! whole aligned SST).

use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};

use brr_sstfile::{
    decompress, get_in_block, read_and_verify_block, read_raw_block, scan_in_block, Block,
    BlockHandle, CompressionType, EntrySizeLimits, Error, Footer, GetResult, PreparedDict,
    SstBloomFilter, SstReader, SyncBlockReader,
};
use brr_testutil::sst::SstBuilder;
use bytes::Bytes;
use rocksdb::{
    BlockBasedIndexType, BlockBasedOptions, ChecksumType, DBCompressionType, FlushOptions, Options,
    DB,
};

/// Drive a reader future to completion. `SyncBlockReader` does blocking std::fs
/// reads, so a current-thread runtime is all that's needed.
fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("build runtime")
        .block_on(future)
}

/// A single SST shape to generate. Varying these covers the footer, index, and
/// compression code paths.
struct Variant {
    name: &'static str,
    compression: DBCompressionType,
    format_version: i32,
    two_level_index: bool,
}

const VARIANTS: &[Variant] = &[
    Variant {
        name: "v5_none_flat",
        compression: DBCompressionType::None,
        format_version: 5,
        two_level_index: false,
    },
    Variant {
        name: "v5_zstd_flat",
        compression: DBCompressionType::Zstd,
        format_version: 5,
        two_level_index: false,
    },
    Variant {
        name: "v5_lz4_flat",
        compression: DBCompressionType::Lz4,
        format_version: 5,
        two_level_index: false,
    },
    Variant {
        name: "v5_snappy_flat",
        compression: DBCompressionType::Snappy,
        format_version: 5,
        two_level_index: false,
    },
    Variant {
        name: "v5_zstd_twolevel",
        compression: DBCompressionType::Zstd,
        format_version: 5,
        two_level_index: true,
    },
    Variant {
        name: "v6_zstd_flat",
        compression: DBCompressionType::Zstd,
        format_version: 6,
        two_level_index: false,
    },
    Variant {
        name: "v7_zstd_flat",
        compression: DBCompressionType::Zstd,
        format_version: 7,
        two_level_index: false,
    },
];

/// Max data blocks to harvest per file — enough variety without bloating the
/// committed corpus.
const MAX_DATA_BLOCKS_PER_FILE: usize = 4;

fn main() {
    let seeds_root = std::env::args_os().nth(1).map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds"),
        PathBuf::from,
    );
    for target in [
        "sst_open",
        "block_data",
        "block_index",
        "decompress",
        "decompress_dict",
        "bloom",
    ] {
        let dir = seeds_root.join(target);
        fs::create_dir_all(&dir).expect("create seed dir");
    }

    // Dictionary-decompression seeds don't need RocksDB — they are built
    // directly with the same zstd/lz4 codecs the crate decodes with.
    match gen_dict_seeds(&seeds_root) {
        Ok(n) => println!("dict seeds       -> {n} seed files"),
        Err(e) => eprintln!("dict seeds       skipped: {e}"),
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    // These targeted seeds are required: failure must not silently leave the
    // new hash/first-key paths cold while reporting successful generation.
    let mut written = gen_block_edge_seeds(tmp.path(), &seeds_root)
        .expect("generate and validate block edge seeds");
    for variant in VARIANTS {
        match gen_variant(variant, tmp.path(), &seeds_root) {
            Ok(n) => {
                written += n;
                println!("variant {:<16} -> {n} seed files", variant.name);
            }
            // A version this RocksDB build can't write shouldn't abort the rest.
            Err(e) => eprintln!("variant {:<16} skipped: {e}", variant.name),
        }
    }

    match gen_bloom_seeds(tmp.path(), &seeds_root) {
        Ok(n) => {
            written += n;
            println!("bloom seeds      -> {n} seed files");
        }
        Err(e) => eprintln!("bloom seeds      skipped: {e}"),
    }

    match gen_open_seeds(tmp.path(), &seeds_root) {
        Ok(n) => {
            written += n;
            println!("open seeds       -> {n} seed files");
        }
        Err(e) => eprintln!("open seeds       skipped: {e}"),
    }

    println!(
        "\nwrote {written} seed files under {}",
        seeds_root.display()
    );
}

fn gen_variant(
    variant: &Variant,
    tmp: &Path,
    seeds_root: &Path,
) -> Result<usize, Box<dyn std::error::Error>> {
    let sst_path = tmp.join(format!("{}.sst", variant.name));
    write_sst(variant, &sst_path)?;
    let file_bytes = fs::read(&sst_path)?;

    let mut written = 0;

    // Whole-file seed for `sst_open`.
    write_seed(
        seeds_root,
        "sst_open",
        &format!("{}.sst", variant.name),
        &file_bytes,
    )?;
    written += 1;

    // Open with the crate's own reader and re-extract the parsed block bodies,
    // which are exactly the bytes `Block::new` / `Block::new_index` consume.
    let reader = block_on(SyncBlockReader::open(&sst_path))?;
    let mut sst = block_on(SstReader::open(reader))?;
    let footer: Footer = sst.footer().clone();

    // Top-level index block — only directly addressable via the footer for
    // format_version 5 (v6+ stores the handle inside the metaindex).
    //
    // The block_index target's first input byte selects the index-value
    // encoding (odd = delta-encoded, even = full-handle); every variant this
    // tool builds is format v4+ without block_align, so their index values
    // are delta-encoded and the seed gets a 0x01 selector. A full-handle
    // re-encode of the same entries is written alongside under a 0x00
    // selector so the non-delta decode path — the block_align layout — is
    // seeded too. (The committed aligned_none_*.bin seeds are index blocks
    // from real `brr-testgen --block-align` tables, which this tool cannot
    // rebuild: the typed rocksdb crate cannot set block_align.)
    if !footer.index_handle.is_null() {
        let index_body = block_on(read_and_verify_block(
            sst.reader(),
            &footer,
            footer.index_handle,
            None,
            true,
        ))?;
        let mut seed = vec![0x01];
        seed.extend_from_slice(&index_body);
        write_seed(
            seeds_root,
            "block_index",
            &format!("{}.bin", variant.name),
            &seed,
        )?;
        written += 1;

        let entries =
            brr_sstfile::Block::new_index(index_body.clone(), true)?.all_keyed_block_handles()?;
        let mut seed = vec![0x00];
        seed.extend_from_slice(&encode_standard_index_block(&entries));
        write_seed(
            seeds_root,
            "block_index",
            &format!("{}_full_handles.bin", variant.name),
            &seed,
        )?;
        written += 1;
    }

    // Data blocks: parsed body for `block_data`, raw (possibly compressed)
    // body for `decompress`.
    let entries = sst.take_data_block_entries()?;
    for (i, (_sep_key, handle)) in entries.iter().take(MAX_DATA_BLOCKS_PER_FILE).enumerate() {
        let body = block_on(read_and_verify_block(
            sst.reader(),
            &footer,
            *handle,
            None,
            true,
        ))?;
        write_seed(
            seeds_root,
            "block_data",
            &format!("{}_{i}.bin", variant.name),
            &body,
        )?;
        written += 1;

        let raw = block_on(read_raw_block(sst.reader(), &footer, *handle, true))?;
        write_seed(
            seeds_root,
            "decompress",
            &format!("{}_{i}.bin", variant.name),
            &raw.data,
        )?;
        written += 1;
    }

    Ok(written)
}

fn write_sst(variant: &Variant, path: &Path) -> Result<(), rocksdb::Error> {
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_format_version(variant.format_version);
    // Small blocks so even a modest key set spans several data blocks (and, for
    // two-level, several index partitions).
    block_opts.set_block_size(512);
    if variant.two_level_index {
        block_opts.set_index_type(BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_metadata_block_size(256);
    } else {
        block_opts.set_index_type(BlockBasedIndexType::BinarySearch);
    }

    let mut opts = Options::default();
    opts.set_block_based_table_factory(&block_opts);
    opts.set_compression_type(variant.compression);

    let mut builder = SstBuilder::new(path, &opts)?;
    // ~200 sorted entries with compressible, repetitive values so the
    // compressed codecs actually engage and produce real compressed blocks.
    for i in 0..200u32 {
        let key = format!("key:{i:08}");
        let value = format!("value-{i:04}-{}", "abcdefgh".repeat(16));
        if i % 17 == 0 {
            // Sprinkle tombstones to exercise the deletion entry types.
            builder.delete(key.as_bytes())?;
        } else {
            builder.put(key.as_bytes(), value.as_bytes())?;
        }
    }
    builder.finish()?;
    Ok(())
}

fn write_seed(
    seeds_root: &Path,
    target: &str,
    name: &str,
    bytes: &[u8],
) -> Result<(), std::io::Error> {
    fs::write(seeds_root.join(target).join(name), bytes)
}

/// Re-encode index entries in the standard 3-varint format with a full
/// BlockHandle in every value — the layout RocksDB writes when index-value
/// delta encoding is off (block_align tables).
fn encode_standard_index_block(entries: &[(Vec<u8>, brr_sstfile::BlockHandle)]) -> Vec<u8> {
    let mut data = Vec::new();
    let restarts = vec![0u32];

    for (key, handle) in entries {
        let mut value = Vec::new();
        encode_varint64(&mut value, handle.offset);
        encode_varint64(&mut value, handle.size);

        encode_varint64(&mut data, 0); // shared_len
        encode_varint64(&mut data, key.len() as u64);
        encode_varint64(&mut data, value.len() as u64);
        data.extend_from_slice(key);
        data.extend_from_slice(&value);
    }

    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    data
}

/// Valid data hash indexes from RocksDB, plus first-key index encodings the
/// typed RocksDB writer cannot select. Validate exact results before writing.
fn gen_block_edge_seeds(
    tmp: &Path,
    seeds_root: &Path,
) -> Result<usize, Box<dyn std::error::Error>> {
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..16u8)
        .map(|i| {
            let mut key = b"key:\0".to_vec();
            key.push(i);
            (key, vec![i; 16 + i as usize])
        })
        .collect();
    for restart_interval in [1, 4] {
        let path = tmp.join(format!("hash_restart_{restart_interval}.sst"));
        let mut table = BlockBasedOptions::default();
        table.set_format_version(5);
        table.set_block_size(4096);
        table.set_block_restart_interval(restart_interval);
        table.set_data_block_index_type(rocksdb::DataBlockIndexType::BinaryAndHash);
        let mut options = Options::default();
        options.set_block_based_table_factory(&table);
        options.set_compression_type(DBCompressionType::None);
        let mut writer = SstBuilder::new(&path, &options)?;
        for (key, value) in &entries {
            writer.put(key, value)?;
        }
        writer.finish()?;
        let reader = block_on(SyncBlockReader::open(&path))?;
        let mut sst = block_on(SstReader::open(reader))?;
        let blocks = sst.take_data_block_entries()?;
        assert_eq!(blocks.len(), 1, "hash seed should fit in one data block");
        let body = block_on(read_and_verify_block(
            sst.reader(),
            sst.footer(),
            blocks[0].1,
            None,
            true,
        ))?;
        let footer = u32::from_le_bytes(body[body.len() - 4..].try_into().unwrap());
        assert_ne!(footer & (1 << 31), 0, "RocksDB omitted the data hash index");
        verify_data_seed(&body, &entries);
        write_seed(
            seeds_root,
            "block_data",
            &format!("hash_restart_{restart_interval}.bin"),
            &body,
        )?;
    }

    for delta in [false, true] {
        let (body, expected) = encode_first_key_index_block(delta);
        let block = Block::new_index_with_first_key(Bytes::copy_from_slice(&body), delta)?;
        assert_eq!(block.all_keyed_block_handles()?, expected);
        assert_eq!(
            block.all_block_handles()?,
            expected.iter().map(|(_, h)| *h).collect::<Vec<_>>()
        );
        for (key, handle) in &expected {
            assert_eq!(block.seek_block_handle_raw(key)?, Some(*handle));
        }
        let mut seed = vec![2 | u8::from(delta)];
        seed.extend_from_slice(&body);
        let name = if delta {
            "first_keys_delta.bin"
        } else {
            "first_keys_full_handles.bin"
        };
        write_seed(seeds_root, "block_index", name, &seed)?;
    }
    Ok(4)
}

fn verify_data_seed(body: &[u8], expected: &[(Vec<u8>, Vec<u8>)]) {
    let block = Block::new(Bytes::copy_from_slice(body)).expect("data seed must parse");
    for (key, value) in expected {
        // Values increase with keys, so earlier entries on the search path
        // fit these exact inclusive limits too.
        let limits = EntrySizeLimits::new(key.len(), value.len());
        match get_in_block(body, block.meta(), key, &limits).expect("seed lookup must succeed") {
            GetResult::Found(actual) => assert_eq!(actual.as_ref(), value),
            _ => panic!("seed lookup missed a known user key"),
        }
    }
    let (key, value) = &expected[0];
    assert!(matches!(
        get_in_block(
            body,
            block.meta(),
            key,
            &EntrySizeLimits::new(key.len() - 1, usize::MAX)
        ),
        Err(Error::KeyTooLarge { .. })
    ));
    assert!(matches!(
        get_in_block(
            body,
            block.meta(),
            key,
            &EntrySizeLimits::new(usize::MAX, value.len() - 1)
        ),
        Err(Error::ValueTooLarge { .. })
    ));
    let limits = EntrySizeLimits::new(key.len(), expected.last().unwrap().1.len());
    let scanned =
        scan_in_block(body, block.meta(), b"", None, &limits).expect("seed scan must succeed");
    assert_eq!(scanned.len(), expected.len());
    for ((key, value), (expected_key, expected_value)) in scanned.iter().zip(expected) {
        assert_eq!(key, expected_key);
        match value {
            GetResult::Found(value) => assert_eq!(value.as_ref(), expected_value),
            _ => panic!("seed scan missed a known value"),
        }
    }
}

/// Two restart groups with shared/binary separator prefixes, positive and
/// negative size deltas, and a multibyte first-key length. Full handles have
/// padding gaps to ensure they cannot accidentally decode as inferred offsets.
fn encode_first_key_index_block(delta: bool) -> (Vec<u8>, Vec<(Vec<u8>, BlockHandle)>) {
    let mut body = Vec::new();
    let mut restarts = Vec::new();
    let mut entries: Vec<(Vec<u8>, BlockHandle)> = Vec::new();
    for (i, size) in [128, 256, 192, 64].into_iter().enumerate() {
        let mut key = b"prefix\0".to_vec();
        key.push(b'a' + i as u8);
        let handle = BlockHandle {
            offset: if delta {
                entries.last().map_or(0, |(_, h)| h.offset + h.size + 5)
            } else {
                i as u64 * 4096
            },
            size,
        };
        let shared = if i % 2 == 0 {
            restarts.push(body.len() as u32);
            0
        } else {
            entries
                .last()
                .unwrap()
                .0
                .iter()
                .zip(&key)
                .take_while(|(a, b)| a == b)
                .count()
        };
        let mut value = Vec::new();
        if delta && shared > 0 {
            let size_delta = size as i64 - entries.last().unwrap().1.size as i64;
            encode_varint64(&mut value, ((size_delta << 1) ^ (size_delta >> 63)) as u64);
        } else {
            encode_varint64(&mut value, handle.offset);
            encode_varint64(&mut value, handle.size);
        }
        // Keep each first user key above the previous separator and at or
        // below this one, including the multibyte-length case.
        let mut first_key = if i == 1 {
            let mut key = entries.last().unwrap().0.clone();
            key.extend(std::iter::repeat_n(b'x', 130));
            key
        } else {
            key.clone()
        };
        first_key.extend_from_slice(&1u64.to_le_bytes());
        encode_varint64(&mut value, first_key.len() as u64);
        value.extend_from_slice(&first_key);
        encode_varint64(&mut body, shared as u64);
        encode_varint64(&mut body, (key.len() - shared) as u64);
        if !delta {
            encode_varint64(&mut body, value.len() as u64);
        }
        body.extend_from_slice(&key[shared..]);
        body.extend_from_slice(&value);
        entries.push((key, handle));
    }
    for restart in &restarts {
        body.extend_from_slice(&restart.to_le_bytes());
    }
    body.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    (body, entries)
}

/// Generate seeds for the `bloom` target: the raw filter-block bodies the bloom
/// parser consumes. A real full-filter SST is produced by RocksDB and the filter
/// block is re-extracted with the crate's own reader (`read_filter_blocks`), so
/// the seed matches the exact on-wire trailer format; a hand-built legacy block
/// covers the parser branch RocksDB's modern full filter never emits.
fn gen_bloom_seeds(tmp: &Path, seeds_root: &Path) -> Result<usize, Box<dyn std::error::Error>> {
    let mut written = 0;

    // Real new-format filter block, dumped from a RocksDB-written SST.
    let sst_path = tmp.join("bloom_full.sst");
    write_bloom_sst(&sst_path)?;
    let reader = block_on(SyncBlockReader::open(&sst_path))?;
    let sst = block_on(SstReader::open(reader))?;
    let filter_blocks = block_on(sst.read_filter_blocks())?;
    if filter_blocks.is_empty() {
        return Err("RocksDB wrote no filter block — check the bloom filter policy".into());
    }
    for (i, body) in filter_blocks.iter().enumerate() {
        verify_bloom_seed(body);
        write_seed(seeds_root, "bloom", &format!("full_{i}.bin"), body)?;
        written += 1;
    }

    // Legacy-format block: `[num_lines * 64 data bytes][num_probes: u8]
    // [num_lines: u32 LE]`. All-ones data so every probe passes and the full
    // probe loop runs. RocksDB's full filter only emits the new format, so this
    // is the only way to seed the legacy branch with a valid block.
    let legacy = build_legacy_bloom_block(4, 6);
    verify_bloom_seed(&legacy);
    write_seed(seeds_root, "bloom", "legacy.bin", &legacy)?;
    written += 1;

    Ok(written)
}

/// Write an SST carrying a full (FastLocalBloom) bloom filter so a real
/// new-format filter block can be re-extracted for the `bloom` seed corpus.
///
/// `bloom::tests` also probes the resulting `bloom/full_0.bin` and relies on
/// its keys and bits per key; changing either means updating that test.
fn write_bloom_sst(path: &Path) -> Result<(), rocksdb::Error> {
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_format_version(5);
    block_opts.set_block_size(512);
    block_opts.set_index_type(BlockBasedIndexType::BinarySearch);
    // NoChecksum so the whole-file sst_open seed built from this SST stays
    // freely mutable (see gen_open_seeds); the extracted filter bodies are
    // identical either way.
    block_opts.set_checksum_type(ChecksumType::NoChecksum);
    // `block_based = false` → RocksDB emits a single full-filter block
    // ("fullfilter.rocksdb.BuiltinBloomFilter") in the new format the parser's
    // `num_probes = byte & 0x1F` path handles, rather than per-block filters.
    block_opts.set_bloom_filter(10.0, false);

    let mut opts = Options::default();
    opts.set_block_based_table_factory(&block_opts);
    opts.set_compression_type(DBCompressionType::None);

    let mut builder = SstBuilder::new(path, &opts)?;
    // Enough distinct keys that the filter spans several 64-byte cache lines,
    // giving the seed realistic `num_lines` / bit density.
    for i in 0..200u32 {
        let key = format!("key:{i:08}");
        let value = format!("value-{i:04}");
        builder.put(key.as_bytes(), value.as_bytes())?;
    }
    builder.finish()?;
    Ok(())
}

/// Generate `sst_open` seeds carrying the optional metaindex blocks
/// `SstReader::open` dispatches on: bloom filters (full and partitioned), a
/// compression dictionary, range deletions, and a Ribbon filter.
///
/// Every metadata block `open` reads is checksum-verified, so a mutation that
/// invents one of these metaindex entries would also have to forge the
/// enclosing block's checksum — coverage-guided mutation alone essentially
/// never reaches these paths; only seeds can. The files are deliberately
/// written with `ChecksumType::NoChecksum` (verification is a no-op for such
/// files), so the fuzzer can additionally mutate block *bodies* freely and
/// reach the filter/dict parse-failure fallback arms, not just the happy
/// paths.
///
/// Each seed is verified for its purpose before being written (mirroring
/// `verify_bloom_seed`): a RocksDB upgrade that quietly stops emitting a
/// block must fail generation, not silently commit a useless seed.
fn gen_open_seeds(tmp: &Path, seeds_root: &Path) -> Result<usize, Box<dyn std::error::Error>> {
    let mut written = 0;

    // Full filter: one "fullfilter." metaindex entry pointing at one bloom
    // block. Same shape gen_bloom_seeds extracts filter bodies from.
    let path = tmp.join("v5_none_fullfilter.sst");
    write_bloom_sst(&path)?;
    {
        let reader = block_on(SyncBlockReader::open(&path))?;
        let mut sst = block_on(SstReader::open(reader))?;
        let filters = block_on(sst.read_filter_blocks())?;
        assert_eq!(
            filters.len(),
            1,
            "full-filter SST must carry one filter block"
        );
        assert!(
            sst.take_bloom_filter().is_some(),
            "full-filter SST must parse a bloom filter at open"
        );
    }
    write_open_seed(seeds_root, "v5_none_fullfilter.sst", &path)?;
    written += 1;

    // Partitioned filter: a "partitionedfilter." entry pointing at a filter
    // index whose entries each point at a per-partition bloom block.
    let path = tmp.join("v5_none_partfilter.sst");
    write_partitioned_filter_sst(&path)?;
    {
        let reader = block_on(SyncBlockReader::open(&path))?;
        let mut sst = block_on(SstReader::open(reader))?;
        let filters = block_on(sst.read_filter_blocks())?;
        // RocksDB cuts filter partitions by ApproximateNumEntries fallback
        // (~47 keys/partition at tiny metadata_block_size), so 160 keys must
        // give several partitions — assert loudly so a rocksdb upgrade can't
        // silently collapse this seed into a single-partition (≈ full) filter.
        assert!(
            filters.len() >= 2,
            "partitioned-filter SST must carry multiple filter partitions, got {}",
            filters.len()
        );
        assert!(
            sst.take_bloom_filter().is_some(),
            "partitioned-filter SST must parse a bloom filter at open"
        );
        // The partition bodies are real new-format bloom blocks — feed one to
        // the bloom target's corpus too.
        verify_bloom_seed(&filters[0]);
        write_seed(seeds_root, "bloom", "partitioned_0.bin", &filters[0])?;
        written += 1;
    }
    write_open_seed(seeds_root, "v5_none_partfilter.sst", &path)?;
    written += 1;

    // Compression dictionary: a "rocksdb.compression_dict" metaindex entry,
    // loaded into a PreparedDict at open and threaded through data-block
    // decompression.
    for (name, compression) in [
        ("v5_zstd_dict.sst", DBCompressionType::Zstd),
        ("v5_lz4_dict.sst", DBCompressionType::Lz4),
    ] {
        let path = tmp.join(name);
        write_dict_sst(&path, compression)?;
        {
            let reader = block_on(SyncBlockReader::open(&path))?;
            let mut sst = block_on(SstReader::open(reader))?;
            assert!(
                sst.take_prepared_dict().is_some(),
                "{name} must carry a compression dictionary block"
            );
        }
        write_open_seed(seeds_root, name, &path)?;
        written += 1;
    }

    // Range deletions: open must refuse the file (phantom-data hazard), but
    // the seed still hands the fuzzer a real "rocksdb.range_del" metaindex
    // entry to mutate. SstFileWriter cannot write range tombstones, so this
    // one goes through a real DB flush.
    let path = write_range_del_sst(tmp)?;
    {
        let reader = block_on(SyncBlockReader::open(&path))?;
        match block_on(SstReader::open(reader)) {
            Err(Error::RangeDeletionsNotSupported) => {}
            Err(other) => panic!(
                "range-del SST must be rejected with RangeDeletionsNotSupported, got {other:?}"
            ),
            Ok(_) => panic!("range-del SST unexpectedly opened"),
        }
    }
    write_open_seed(seeds_root, "v5_none_rangedel.sst", &path)?;
    written += 1;

    // Ribbon filter: open must refuse the file by policy name. Also DB-flushed
    // (SstFileWriter ignores the ribbon policy's table-level plumbing).
    let path = write_ribbon_sst(tmp)?;
    {
        let reader = block_on(SyncBlockReader::open(&path))?;
        match block_on(SstReader::open(reader)) {
            Err(Error::Format(msg)) if msg.contains("Ribbon filters not supported") => {}
            Err(other) => panic!("Ribbon SST must be rejected by policy name, got {other:?}"),
            Ok(_) => panic!("Ribbon SST unexpectedly opened"),
        }
    }
    write_open_seed(seeds_root, "v5_none_ribbon.sst", &path)?;
    written += 1;

    Ok(written)
}

/// Emit a whole-file `sst_open` seed, first pinning the file *shape* the seed's
/// name and gen_open_seeds' NoChecksum mutation-freedom claim rest on. The
/// behavioral asserts above can't catch a silently misapplied RocksDB option
/// (e.g. options passed alongside `DB::open_cf`'s CF list are discarded), so
/// check the footer bytes directly: format_version 5 places the checksum-type
/// byte first in the 53-byte footer and the version at bytes 41..45
/// (`coding::decode_footer`).
fn write_open_seed(
    seeds_root: &Path,
    name: &str,
    sst_path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let file = fs::read(sst_path)?;
    assert!(file.len() >= 53, "{name}: too short for an SST footer");
    let footer = &file[file.len() - 53..];
    let version = u32::from_le_bytes(footer[41..45].try_into().unwrap());
    assert_eq!(
        version, 5,
        "{name}: expected format_version 5, got {version}"
    );
    assert_eq!(
        footer[0], 0,
        "{name}: expected NoChecksum (0), got checksum type {}",
        footer[0]
    );
    write_seed(seeds_root, "sst_open", name, &file)?;
    Ok(())
}

/// Partitioned-filter SST via SstFileWriter — single-version by construction
/// (unique user keys), so it opens cleanly; multi-version files are rejected
/// at open. Options mirror the rejection-test fixtures.
fn write_partitioned_filter_sst(path: &Path) -> Result<(), rocksdb::Error> {
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_format_version(5);
    block_opts.set_index_type(BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(128);
    block_opts.set_block_size(128);
    block_opts.set_checksum_type(ChecksumType::NoChecksum);

    let mut opts = Options::default();
    opts.set_block_based_table_factory(&block_opts);
    opts.set_compression_type(DBCompressionType::None);

    let mut builder = SstBuilder::new(path, &opts)?;
    // ~47 keys/partition is the floor RocksDB's ApproximateNumEntries fallback
    // yields for tiny metadata block sizes; 160 keys → 3-4 filter partitions.
    for i in 0..160u32 {
        let key = format!("key:{i:08}");
        let value = vec![b'v'; 64];
        builder.put(key.as_bytes(), &value)?;
    }
    builder.finish()?;
    Ok(())
}

/// Dict-compressed SST: a nonzero `max_dict_bytes` makes RocksDB buffer data
/// blocks and emit the "rocksdb.compression_dict" metaindex block.
fn write_dict_sst(path: &Path, compression: DBCompressionType) -> Result<(), rocksdb::Error> {
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_format_version(5);
    block_opts.set_index_type(BlockBasedIndexType::BinarySearch);
    block_opts.set_block_size(128);
    block_opts.set_checksum_type(ChecksumType::NoChecksum);

    let mut opts = Options::default();
    opts.set_block_based_table_factory(&block_opts);
    opts.set_compression_type(compression);
    // (window_bits, level, strategy, max_dict_bytes)
    opts.set_compression_options(-14, 6, 0, 16384);
    if compression == DBCompressionType::Zstd {
        opts.set_zstd_max_train_bytes(65536);
    }

    let mut builder = SstBuilder::new(path, &opts)?;
    // Repetitive values across many small blocks so dictionary sampling has
    // material to work with and the dict actually pays off.
    for i in 0..400u32 {
        let key = format!("key:{i:08}");
        let value = format!("value-{i:04}-{}", "abcdefgh".repeat(16));
        builder.put(key.as_bytes(), value.as_bytes())?;
    }
    builder.finish()?;
    Ok(())
}

/// Flush a real DB containing a range tombstone and return the resulting SST.
fn write_range_del_sst(tmp: &Path) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let db_path = tmp.join("range_del.db");
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_format_version(5);
    block_opts.set_checksum_type(ChecksumType::NoChecksum);

    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.set_block_based_table_factory(&block_opts);
    opts.set_compression_type(DBCompressionType::None);

    // delete_range is CF-scoped in the rocksdb crate, and a plain DB::open
    // registers no named handles — open with an explicit default CF. The CF
    // must carry its own copy of `opts`: `DB::open_cf` builds listed CFs with
    // `Options::default()`, silently dropping the table factory (and with it
    // the format-version/NoChecksum shape this seed advertises).
    let db = DB::open_cf_with_opts(
        &opts,
        &db_path,
        [(rocksdb::DEFAULT_COLUMN_FAMILY_NAME, opts.clone())],
    )?;
    db.put(b"key:00000000", b"kept-below-range")?;
    db.put(b"key:00000005", b"deleted-by-range")?;
    db.put(b"key:00000009", b"kept-above-range")?;
    let cf = db
        .cf_handle(rocksdb::DEFAULT_COLUMN_FAMILY_NAME)
        .ok_or("default column family missing")?;
    db.delete_range_cf(cf, b"key:00000002", b"key:00000008")?;
    flushed_sst_path(&db, &db_path)
}

/// Flush a real DB configured with a Ribbon filter and return the resulting SST.
fn write_ribbon_sst(tmp: &Path) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let db_path = tmp.join("ribbon.db");
    let mut block_opts = BlockBasedOptions::default();
    block_opts.set_format_version(5);
    block_opts.set_index_type(BlockBasedIndexType::BinarySearch);
    block_opts.set_ribbon_filter(10.0);
    block_opts.set_checksum_type(ChecksumType::NoChecksum);

    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.set_block_based_table_factory(&block_opts);
    opts.set_compression_type(DBCompressionType::None);

    let db = DB::open(&opts, &db_path)?;
    for i in 0..200u32 {
        let key = format!("key:{i:08}");
        db.put(key.as_bytes(), b"value")?;
    }
    flushed_sst_path(&db, &db_path)
}

/// Flush `db` and return the path of its single live SST.
fn flushed_sst_path(db: &DB, db_path: &Path) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let mut flush_opts = FlushOptions::default();
    flush_opts.set_wait(true);
    db.flush_opt(&flush_opts)?;
    let live_files = db.live_files()?;
    if live_files.len() != 1 {
        return Err(format!("expected one flushed SST, got {}", live_files.len()).into());
    }
    let sst_path = db_path.join(live_files[0].name.trim_start_matches('/'));
    if !sst_path.is_file() {
        return Err(format!("flushed SST not found at {}", sst_path.display()).into());
    }
    Ok(sst_path)
}

/// Build a valid legacy-format bloom block with all-ones data.
fn build_legacy_bloom_block(num_lines: u32, num_probes: u8) -> Vec<u8> {
    const LINE_BYTES: usize = 64;
    let mut block = vec![0xFFu8; num_lines as usize * LINE_BYTES];
    block.push(num_probes);
    block.extend_from_slice(&num_lines.to_le_bytes());
    block
}

/// Decode a generated bloom seed back through the strict parser and probe it, so
/// a seed can never be committed unless it parses and its `may_contain` probe
/// loop stays in bounds.
fn verify_bloom_seed(body: &[u8]) {
    let filter = SstBloomFilter::from_block(Bytes::copy_from_slice(body))
        .expect("generated bloom seed must parse via from_block");
    let _ = filter.may_contain(b"key:00000000");
    let _ = filter.may_contain(b"");
}

/// LEB128 varint, matching `coding::decode_varint64` on the read side.
fn encode_varint64(buf: &mut Vec<u8>, mut val: u64) {
    while val >= 0x80 {
        buf.push((val as u8) | 0x80);
        val >>= 7;
    }
    buf.push(val as u8);
}

/// A compressed block body in the form the production read path hands to
/// `decompress`: a varint decompressed-size prefix followed by the codec
/// payload.
fn body_with_size_prefix(orig_len: usize, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(10 + payload.len());
    encode_varint64(&mut body, orig_len as u64);
    body.extend_from_slice(payload);
    body
}

/// Pack a `decompress_dict` seed: `[dict_len: u16 LE][dict][block body]`, the
/// layout the `decompress_dict` fuzz target parses.
fn dict_seed_bytes(dict: &[u8], body: &[u8]) -> Vec<u8> {
    let dict_len = u16::try_from(dict.len()).expect("seed dictionary fits in u16");
    let mut out = Vec::with_capacity(2 + dict.len() + body.len());
    out.extend_from_slice(&dict_len.to_le_bytes());
    out.extend_from_slice(dict);
    out.extend_from_slice(body);
    out
}

/// Generate seeds for the `decompress_dict` target: real LZ4+dict / Zstd+dict
/// blocks so the fuzzer starts on the FFI happy path with a live dictionary,
/// rather than spending its budget synthesizing a valid dict-compressed frame
/// by chance.
fn gen_dict_seeds(seeds_root: &Path) -> Result<usize, Box<dyn std::error::Error>> {
    // A representative content dictionary shaped like the SST builder's values,
    // so the codecs actually reference it. Round-trip correctness only needs the
    // compress and decompress sides to agree on the bytes: the crate's
    // `PreparedDict` decodes with `DecoderDictionary::copy(dict)`, the mirror of
    // the `EncoderDictionary::copy(dict)` used here, and LZ4 uses the raw bytes
    // on both sides.
    let dict: Vec<u8> = b"value-0000-abcdefghabcdefghabcdefghabcdefgh".repeat(8);

    // Sample bodies: empty (size-0 edge), small, and a larger highly compressible
    // payload that leans on the dictionary.
    let samples: [(&str, Vec<u8>); 3] = [
        ("empty", Vec::new()),
        ("small", b"value-0001-abcdefgh".to_vec()),
        ("repetitive", b"value-0042-abcdefgh".repeat(64)),
    ];

    let enc = zstd::dict::EncoderDictionary::copy(&dict, 3);
    let mut written = 0;
    for (name, sample) in &samples {
        // Zstd + dict.
        let frame = zstd::bulk::Compressor::with_prepared_dictionary(&enc)?.compress(sample)?;
        let body = body_with_size_prefix(sample.len(), &frame);
        verify_dict_roundtrip(CompressionType::Zstd, &dict, &body, sample);
        write_seed(
            seeds_root,
            "decompress_dict",
            &format!("zstd_{name}"),
            &dict_seed_bytes(&dict, &body),
        )?;
        written += 1;

        // Lz4 + dict.
        let block = lz4_flex::block::compress_with_dict(sample, &dict);
        let body = body_with_size_prefix(sample.len(), &block);
        verify_dict_roundtrip(CompressionType::Lz4, &dict, &body, sample);
        write_seed(
            seeds_root,
            "decompress_dict",
            &format!("lz4_{name}"),
            &dict_seed_bytes(&dict, &body),
        )?;
        written += 1;
    }
    Ok(written)
}

/// Decode a freshly built block body back through the crate's own dictionary
/// decompression and assert it reproduces the original sample, so a seed can
/// never be committed unless it lands on the FFI happy path the target exists to
/// exercise.
fn verify_dict_roundtrip(codec: CompressionType, dict: &[u8], body: &[u8], expected: &[u8]) {
    let prepared = PreparedDict::new(dict);
    let got = decompress(body, codec, Some(&prepared))
        .unwrap_or_else(|e| panic!("{codec:?}+dict seed failed to decompress: {e}"));
    assert_eq!(
        got, expected,
        "{codec:?}+dict seed did not round-trip to the original sample"
    );
}
