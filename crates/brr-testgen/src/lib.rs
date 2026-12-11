//! Test data generator library for BRR end-to-end testing.
//!
//! Provides functions to generate SST files and V2 manifests for testing.

mod aligned_sst;

use anyhow::{anyhow, Context, Result};
use brr_protocol::compute_slot;
use brr_storage::manifest::keyspace::{get_slot_group_ranges, slot_group_name};
use brr_storage::{FileInfo, KeyspaceManifest, SlotGroupSpec};
use rocksdb::{BlockBasedIndexType, DBCompressionType, SstFileWriter};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as FmtWrite;
use std::fs;
use std::io::Read as _;
use std::path::Path;
use std::thread;
use std::time::Instant;

/// Compression configuration for SST file generation.
#[derive(Debug, Clone)]
pub struct CompressionConfig {
    /// Compression algorithm to use.
    pub compression_type: DBCompressionType,
    /// Maximum dictionary size in bytes (0 = disabled).
    /// Works with both Zstd and LZ4 — RocksDB uses ZDICT_trainFromBuffer
    /// (from the zstd library) to train dictionaries for all algorithms.
    pub max_dict_bytes: i32,
    /// Maximum training data for dictionary trainer (0 = disabled).
    /// Despite the name in the RocksDB API (`zstd_max_train_bytes`), this
    /// controls dictionary training for all compression algorithms including LZ4.
    pub max_train_bytes: i32,
    /// Compression level. Interpretation depends on algorithm:
    /// - Zstd: 1-22, default 3. Higher = better ratio, slower compression.
    /// - LZ4: ignored (LZ4 has no compression level).
    pub level: i32,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            compression_type: DBCompressionType::None,
            max_dict_bytes: 0,
            max_train_bytes: 0,
            level: 3,
        }
    }
}

/// Value generation format for test data.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ValueFormat {
    /// Random bytes with uniform size (32-96 bytes). Original format.
    #[default]
    RandomBytes,
    /// YCSB-style JSON values with mixed sizes for realistic benchmarking.
    /// Distribution: ~50% small (100-200B), ~35% medium (500B-2KB), ~15% large (5KB-10KB).
    /// Average ~1KB per value. Uses random alphanumeric field data (incompressible).
    Ycsb,
    /// Structured JSON values with repeated field names, common patterns, and
    /// partial randomness. Designed to be compressible (~60-80% ratio with LZ4+dict)
    /// while still being realistic. Same size distribution as Ycsb for medium/large.
    /// For small targets (<=300B), uses 6 fields of purely structured/enum content
    /// with no random padding, producing realistic ~150-250B JSON records.
    YcsbCompressible,
}

/// SST table layout for generated data.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TableLayout {
    /// Partitioned index/filter blocks tuned for production block-cache usage.
    #[default]
    Partitioned,
    /// Full, unpartitioned index/filter blocks suited to benchmark runs that
    /// keep metadata resident outside the block cache.
    Unpartitioned,
}

/// Configuration for generating test data.
#[derive(Debug, Clone)]
pub struct TestDataConfig {
    /// Keyspace name.
    pub keyspace: String,
    /// Total number of keys to generate (divided evenly across slot groups).
    pub num_keys: u64,
    /// Number of slot groups.
    pub num_slot_groups: u32,
    /// Version string for the manifest.
    pub version: String,
    /// Random seed for deterministic generation.
    pub seed: u64,
    /// Compression configuration.
    pub compression: CompressionConfig,
    /// Target SST file size in bytes before splitting into a new file.
    pub target_sst_size: u64,
    /// Value generation format.
    pub value_format: ValueFormat,
    /// Target value size in bytes. When set, overrides the default size behavior:
    /// - RandomBytes: generates values of exactly this size (default: random 32-96 bytes).
    /// - Ycsb: generates JSON values targeting this size (default: mixed 100B-10KB).
    pub value_size: Option<u32>,
    /// SST table layout.
    pub table_layout: TableLayout,
    /// Data block size in bytes.
    pub block_size: usize,
    /// Bits per key for the bloom filter policy installed on generated SST
    /// files. Values at or below zero disable the filter entirely.
    pub bloom_bits_per_key: i32,
    /// Use hash index within data blocks (kDataBlockBinaryAndHash).
    pub use_data_block_hash_index: bool,
    /// Pad every data block to a `block_size` boundary
    /// (`BlockBasedTableOptions::block_align`), so a random block read costs
    /// one device page instead of straddling two. Requires
    /// `compression=none`; generation fails otherwise.
    pub block_align: bool,
    /// Skip storing expected data in memory (for large datasets where verification isn't needed).
    pub skip_expected_data: bool,
}

impl Default for TestDataConfig {
    fn default() -> Self {
        Self {
            keyspace: "test".to_string(),
            num_keys: 100,
            num_slot_groups: 64,
            version: "v1".to_string(),
            seed: 42,
            compression: CompressionConfig::default(),
            // Large enough to keep SST fanout low while staying within conservative
            // operational bounds.
            target_sst_size: 1024 * 1024 * 1024, // 1 GiB
            value_format: ValueFormat::default(),
            value_size: None,
            table_layout: TableLayout::default(),
            block_size: 4096,
            bloom_bits_per_key: 10,
            use_data_block_hash_index: false,
            block_align: false,
            skip_expected_data: false,
        }
    }
}

/// Result of test data generation.
#[derive(Debug)]
pub struct GeneratedTestData {
    /// The generated keyspace manifest.
    pub manifest: KeyspaceManifest,
    /// Path to the manifest file.
    pub manifest_path: std::path::PathBuf,
    /// Map of key -> value for verification.
    pub expected_data: BTreeMap<String, Vec<u8>>,
    /// The configuration the data was generated with. Snapshot updates reuse
    /// it so rebuilt slot groups keep the base's SST format options.
    pub config: TestDataConfig,
}

/// Configuration for generating a successor snapshot version of existing data.
#[derive(Debug, Clone)]
pub struct SnapshotUpdateConfig {
    /// Key indices from the base to override with new values.
    pub override_key_indices: Vec<u64>,
    /// Key indices to add as new keys (should not exist in base).
    pub new_key_indices: Vec<u64>,
    /// Key indices from the base to delete.
    pub delete_key_indices: Vec<u64>,
    /// Random seed for deterministic value generation.
    pub seed: u64,
}

/// Result of snapshot-update generation.
#[derive(Debug)]
pub struct GeneratedSnapshotUpdate {
    /// The updated keyspace manifest (complete snapshot for the new version).
    pub manifest: KeyspaceManifest,
    /// Path to the manifest file.
    pub manifest_path: std::path::PathBuf,
    /// Merged expected data: base with overrides/additions applied and deletions removed.
    pub expected_data: BTreeMap<String, Vec<u8>>,
    /// Keys that no longer exist in the new snapshot.
    pub deleted_keys: Vec<String>,
}

/// Internal representation of an update operation on a single key.
enum UpdateEntry {
    Put(Vec<u8>),
    Delete,
}

/// Simple deterministic PRNG (xorshift64).
pub struct Rng {
    state: u64,
}

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 { 1 } else { seed },
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    pub fn next_bytes(&mut self, len: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(len);
        while bytes.len() < len {
            let n = self.next_u64();
            for b in n.to_le_bytes() {
                if bytes.len() < len {
                    bytes.push(b);
                }
            }
        }
        bytes
    }

    /// Generate alphanumeric string of given length.
    pub fn next_alphanumeric(&mut self, len: usize) -> String {
        let mut result = String::with_capacity(len);
        self.write_alphanumeric(&mut result, len);
        result
    }

    /// Write alphanumeric characters directly to a buffer (avoids allocation).
    pub fn write_alphanumeric(&mut self, buf: &mut String, len: usize) {
        const CHARSET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
        buf.reserve(len);
        for _ in 0..len {
            let idx = (self.next_u64() as usize) % CHARSET.len();
            buf.push(CHARSET[idx] as char);
        }
    }
}

/// Generate `count` key indices (0 through count-1) already in lexicographic string order.
///
/// Uses a decimal trie DFS traversal to produce keys in the order:
/// "0", "1", "10", "100", ..., "2", "20", ...
///
/// This is O(n) with zero allocations, replacing the previous collect-then-sort
/// approach that was O(n log n) with O(n) String allocations.
fn generate_keys_in_lex_order(count: u64) -> Vec<u64> {
    let mut keys = Vec::with_capacity(count as usize);
    if count == 0 {
        return keys;
    }
    keys.push(0);
    for first_digit in 1..=9u64 {
        if keys.len() as u64 >= count {
            break;
        }
        lex_dfs(first_digit, count, &mut keys);
    }
    keys
}

/// DFS helper: visit integer `n` and all its decimal descendants in lex order.
fn lex_dfs(n: u64, limit: u64, keys: &mut Vec<u64>) {
    if n >= limit {
        return;
    }
    keys.push(n);
    if keys.len() as u64 >= limit {
        return;
    }
    // Only recurse if children (n*10 + d) could be < limit
    let base = match n.checked_mul(10) {
        Some(b) if b < limit => b,
        _ => return,
    };
    for d in 0..=9u64 {
        let child = base + d;
        // Children are numerically ordered and same-length, so lex order = numeric order.
        // Once a child >= limit, all subsequent children are too.
        if child >= limit {
            break;
        }
        if keys.len() as u64 >= limit {
            return;
        }
        lex_dfs(child, limit, keys);
    }
}

/// Size class for YCSB value generation.
enum YcsbSizeClass {
    /// Small: 1-2 fields, 100-200 bytes total
    Small,
    /// Medium: 5-10 fields, 500B-2KB total
    Medium,
    /// Large: 20-50 fields, 5KB-10KB total
    Large,
}

/// Generate a YCSB-style JSON value with mixed sizes.
///
/// Distribution:
/// - ~50% small (100-200 bytes, 1-2 fields)
/// - ~35% medium (500B-2KB, 5-10 fields)
/// - ~15% large (5KB-10KB, 20-50 fields)
///
/// Format: `{"field0":"xxx...","field1":"xxx...",...}`
/// Each field has random alphanumeric data for compressibility similar to real workloads.
fn generate_ycsb_value(rng: &mut Rng, target_override: Option<u32>) -> Vec<u8> {
    let (num_fields, target_size) = if let Some(target) = target_override {
        // Fixed target size: pick field count to keep structure reasonable.
        let target = target as usize;
        let fields = if target < 200 {
            1
        } else if target < 2000 {
            5
        } else {
            10
        };
        (fields, target)
    } else {
        // Pick size class based on weighted distribution
        let roll = rng.next_u64() % 100;
        let size_class = if roll < 50 {
            YcsbSizeClass::Small
        } else if roll < 85 {
            YcsbSizeClass::Medium
        } else {
            YcsbSizeClass::Large
        };

        match size_class {
            YcsbSizeClass::Small => {
                let fields = 1 + (rng.next_u64() % 2) as usize; // 1-2 fields
                let size = 100 + (rng.next_u64() % 100) as usize; // 100-200 bytes
                (fields, size)
            }
            YcsbSizeClass::Medium => {
                let fields = 5 + (rng.next_u64() % 6) as usize; // 5-10 fields
                let size = 500 + (rng.next_u64() % 1500) as usize; // 500-2000 bytes
                (fields, size)
            }
            YcsbSizeClass::Large => {
                let fields = 20 + (rng.next_u64() % 31) as usize; // 20-50 fields
                let size = 5000 + (rng.next_u64() % 5000) as usize; // 5000-10000 bytes
                (fields, size)
            }
        }
    };

    // Calculate overhead for JSON structure: {"field0":"...","field1":"...",...}
    // Each field adds: "fieldN":"" + comma (except last) = ~12 bytes overhead per field
    let overhead_per_field = 12;
    let base_overhead = 2; // {}
    let total_overhead = base_overhead + (overhead_per_field * num_fields);

    // Calculate how much data to put in each field
    let data_space = target_size.saturating_sub(total_overhead);
    let data_per_field = data_space / num_fields;

    // Build JSON manually for efficiency, writing directly to avoid allocations
    let mut result = String::with_capacity(target_size + 64);
    result.push('{');

    for i in 0..num_fields {
        if i > 0 {
            result.push(',');
        }
        write!(result, "\"field{}\":\"", i).unwrap();

        // Generate alphanumeric data directly into result buffer
        rng.write_alphanumeric(&mut result, data_per_field);
        result.push('"');
    }

    result.push('}');
    result.into_bytes()
}

/// Generate a compressible YCSB-style JSON value.
///
/// Same size distribution as `generate_ycsb_value`, but uses patterns that
/// compress well: repeated field names, common string prefixes, enum-like
/// values, and only partial randomness. Achieves ~60-80% compression ratio
/// with LZ4+dict (vs ~100% for the random-alphanumeric variant).
fn generate_ycsb_compressible_value(rng: &mut Rng, target_override: Option<u32>) -> Vec<u8> {
    let (num_fields, target_size) = if let Some(target) = target_override {
        let target = target as usize;
        let fields = if target <= 300 {
            6
        } else if target < 2000 {
            8
        } else {
            15
        };
        (fields, target)
    } else {
        let roll = rng.next_u64() % 100;
        if roll < 50 {
            (6, 100 + (rng.next_u64() % 100) as usize)
        } else if roll < 85 {
            (8, 500 + (rng.next_u64() % 1500) as usize)
        } else {
            (15, 5000 + (rng.next_u64() % 5000) as usize)
        }
    };

    // Realistic field names that repeat across values (compresses well with dict)
    const FIELD_NAMES: &[&str] = &[
        "user_id",
        "session_id",
        "timestamp",
        "event_type",
        "request_path",
        "response_code",
        "duration_ms",
        "region",
        "device_type",
        "app_version",
        "feature_flags",
        "payload",
        "metadata",
        "trace_id",
        "span_id",
    ];

    // Common enum-like values that repeat across records
    const REGIONS: &[&str] = &["us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"];
    const EVENTS: &[&str] = &[
        "page_view",
        "click",
        "purchase",
        "signup",
        "logout",
        "search",
    ];
    const DEVICES: &[&str] = &["desktop", "mobile", "tablet"];
    const PATHS: &[&str] = &[
        "/api/v1/users",
        "/api/v1/products",
        "/api/v1/orders",
        "/api/v1/search",
        "/api/v1/recommendations",
        "/api/v2/feed",
    ];

    let overhead_per_field = 12;
    let base_overhead = 2;
    let total_overhead = base_overhead + (overhead_per_field * num_fields);
    let data_space = target_size.saturating_sub(total_overhead);
    let data_per_field = data_space / num_fields.max(1);

    let mut result = String::with_capacity(target_size + 64);
    result.push('{');

    for i in 0..num_fields {
        if i > 0 {
            result.push(',');
        }
        let field_name = FIELD_NAMES[i % FIELD_NAMES.len()];
        write!(result, "\"{}\":\"", field_name).unwrap();

        // Mix compressible patterns with some randomness.
        // Each field writes a structured prefix then fills the rest with
        // random alphanumeric data (not padding chars) so values have
        // realistic entropy.
        let field_start = result.len();
        match i % 6 {
            0 => {
                // UUID-like: common prefix + random suffix
                write!(result, "550e8400-e29b-41d4-a716-{:012x}", rng.next_u64()).unwrap();
            }
            1 => {
                // Enum-like value
                let val = REGIONS[rng.next_u64() as usize % REGIONS.len()];
                result.push_str(val);
            }
            2 => {
                // Numeric-ish timestamp
                write!(
                    result,
                    "2026-03-22T14:{:02}:{:02}Z",
                    rng.next_u64() % 60,
                    rng.next_u64() % 60
                )
                .unwrap();
            }
            3 => {
                // Event/path enum
                let val = EVENTS[rng.next_u64() as usize % EVENTS.len()];
                result.push_str(val);
                result.push_str(" from ");
                let path = PATHS[rng.next_u64() as usize % PATHS.len()];
                result.push_str(path);
            }
            4 => {
                // Device info
                let dev = DEVICES[rng.next_u64() as usize % DEVICES.len()];
                result.push_str(dev);
                result.push_str("/app-v2.1.");
                write!(result, "{}", rng.next_u64() % 100).unwrap();
            }
            _ => {
                // Session token
                write!(result, "sess_{:08x}", rng.next_u64()).unwrap();
            }
        }
        // Fill remaining field space with random alphanumeric content,
        // but skip for small targets where structured content alone is
        // sufficient and random fill would hurt compressibility.
        if target_size > 300 {
            let written = result.len() - field_start;
            let remaining = data_per_field.saturating_sub(written);
            rng.write_alphanumeric(&mut result, remaining);
        }
        result.push('"');
    }

    result.push('}');
    result.into_bytes()
}

/// Generate test data for a keyspace.
///
/// Creates SST files and a V2 manifest in the specified output directory.
/// Returns the manifest and a map of expected key-value pairs for verification.
pub fn generate_test_data(output_dir: &Path, config: &TestDataConfig) -> Result<GeneratedTestData> {
    let num_slot_groups = config.num_slot_groups;
    let keys_per_group = config.num_keys.div_ceil(num_slot_groups as u64);

    // Create output directory structure
    let keyspace_dir = output_dir.join(&config.keyspace);
    fs::create_dir_all(&keyspace_dir).context("Failed to create keyspace directory")?;

    let manifests_dir = output_dir.join("manifests");
    fs::create_dir_all(&manifests_dir).context("Failed to create manifests directory")?;

    // Calculate canonical slot-group ranges.
    let slot_ranges = calculate_slot_ranges(num_slot_groups);

    // Pre-create slot-group directories (must be done sequentially).
    for (start_slot, end_slot) in &slot_ranges {
        let group_dir = keyspace_dir.join(slot_group_name(*start_slot, *end_slot));
        fs::create_dir_all(&group_dir).context("Failed to create slot group directory")?;
    }

    // Generate SST files for each slot group in parallel, using std::thread.
    #[allow(clippy::type_complexity)]
    let mut handles = Vec::with_capacity(slot_ranges.len());
    let base_seed = config.seed;
    for (group_idx, (start_slot, end_slot)) in slot_ranges.iter().copied().enumerate() {
        let group_dir = keyspace_dir.join(slot_group_name(start_slot, end_slot));
        let keyspace = config.keyspace.clone();
        let compression = config.compression.clone();
        let value_format = config.value_format;
        let value_size = config.value_size;
        let table_layout = config.table_layout;
        let block_size = config.block_size;
        let bloom_bits_per_key = config.bloom_bits_per_key;
        let use_data_block_hash_index = config.use_data_block_hash_index;
        let block_align = config.block_align;
        let skip_expected_data = config.skip_expected_data;
        let target_sst_size = config.target_sst_size;
        handles.push(thread::spawn(
            move || -> Result<(SlotGroupSpec, BTreeMap<String, Vec<u8>>)> {
                let (file_infos, shard_data) = generate_sst_files_with_data(
                    &group_dir,
                    &keyspace,
                    keys_per_group,
                    start_slot,
                    end_slot,
                    base_seed + group_idx as u64,
                    "data",
                    &compression,
                    target_sst_size,
                    value_format,
                    value_size,
                    table_layout,
                    block_size,
                    bloom_bits_per_key,
                    use_data_block_hash_index,
                    block_align,
                    skip_expected_data,
                )?;

                Ok((
                    SlotGroupSpec {
                        start_slot,
                        end_slot,
                        base: file_infos,
                    },
                    shard_data,
                ))
            },
        ));
    }

    // Collect results and handle errors
    let mut slot_groups: Vec<SlotGroupSpec> = Vec::new();
    let mut all_expected_data: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    for handle in handles {
        let result = handle
            .join()
            .map_err(|_| anyhow!("Slot-group generation thread panicked"))?;
        let (slot_group_spec, shard_data) =
            result.map_err(|e| anyhow!("Slot-group generation failed: {}", e))?;
        slot_groups.push(slot_group_spec);
        all_expected_data.extend(shard_data);
    }

    // Sort slot groups by canonical range to ensure deterministic ordering.
    slot_groups.sort_by_key(|g| (g.start_slot, g.end_slot));

    // Generate manifest
    let manifest = KeyspaceManifest {
        keyspace: config.keyspace.clone(),
        version: config.version.clone(),
        remove: false,
        num_slot_groups,
        slot_groups,
        stale_after_secs: None,
    };

    let manifest_path = manifests_dir.join(format!("{}.json", config.keyspace));
    let manifest_json = manifest.to_json().context("Failed to serialize manifest")?;
    fs::write(&manifest_path, &manifest_json).context("Failed to write manifest")?;

    Ok(GeneratedTestData {
        manifest,
        manifest_path,
        expected_data: all_expected_data,
        config: config.clone(),
    })
}

/// Calculate canonical slot-group ranges.
pub fn calculate_slot_ranges(num_slot_groups: u32) -> Vec<(u16, u16)> {
    get_slot_group_ranges(num_slot_groups)
}

/// Maximum uncompressed buffer before forcing a split (safety cap for first file
/// before we know the compression ratio). 512MB allows up to 8:1 ratio.
const MAX_UNCOMPRESSED_BUFFER: u64 = 512 * 1024 * 1024;

/// Compute a streaming SHA256 checksum without loading the file into memory.
fn streaming_checksum(path: &Path) -> Result<(String, u64)> {
    let file = fs::File::open(path).context("Failed to open SST file for checksum")?;
    let size = file.metadata()?.len();
    let mut reader = std::io::BufReader::with_capacity(1024 * 1024, file);
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        let n = reader.read(&mut buf).context("Failed to read SST file")?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let checksum = format!("sha256:{}", hex::encode(hasher.finalize()));
    Ok((checksum, size))
}

/// Build a FileInfo from an SST file path, computing its SHA256 checksum.
fn file_info_for_sst(path: &Path) -> Result<FileInfo> {
    let (checksum, size_bytes) = streaming_checksum(path)?;
    let abs_path = fs::canonicalize(path).context("Failed to get absolute path")?;
    let url = format!("file://{}", abs_path.display());
    FileInfo::new(&url, &checksum, size_bytes)
        .map_err(|e| anyhow::anyhow!("Failed to create FileInfo: {}", e))
}

/// Configure RocksDB options for SST file writing.
fn make_sst_options(
    compression: &CompressionConfig,
    table_layout: TableLayout,
    block_size: usize,
    bloom_bits_per_key: i32,
    use_data_block_hash_index: bool,
) -> rocksdb::Options {
    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();

    // A non-positive bits-per-key disables the filter entirely.
    let use_bloom_filter = bloom_bits_per_key > 0;

    block_opts.set_block_size(block_size);
    if use_bloom_filter {
        block_opts.set_bloom_filter(f64::from(bloom_bits_per_key), false);
    }
    match table_layout {
        TableLayout::Partitioned => {
            // Partitioned index: splits index into ~4KB blocks for fine-grained caching.
            block_opts.set_index_type(BlockBasedIndexType::TwoLevelIndexSearch);
            if use_bloom_filter {
                // Partitioned bloom filters: same benefit as partitioned index.
                block_opts.set_partition_filters(true);
            }
            // Metadata block size for partitions (4KB = typical block cache unit).
            block_opts.set_metadata_block_size(4096);
        }
        TableLayout::Unpartitioned => {
            block_opts.set_index_type(BlockBasedIndexType::BinarySearch);
            block_opts.set_partition_filters(false);
        }
    }
    if use_data_block_hash_index {
        block_opts.set_data_block_index_type(rocksdb::DataBlockIndexType::BinaryAndHash);
        block_opts.set_data_block_hash_ratio(0.75);
    }
    opts.set_block_based_table_factory(&block_opts);

    opts.set_compression_type(compression.compression_type);
    opts.set_compression_options(-14, compression.level, 0, compression.max_dict_bytes);
    if compression.max_dict_bytes > 0 {
        // Despite the method name, this controls dictionary training for all
        // algorithms — RocksDB always uses ZDICT_trainFromBuffer internally.
        opts.set_zstd_max_train_bytes(compression.max_train_bytes);
    }
    opts
}

/// Render the `make_sst_options` configuration as a RocksDB options string
/// with `block_align=true` added — the form [`aligned_sst::AlignedSstWriter`]
/// needs, since block alignment is unreachable through the typed rust API.
/// Keep the choices here in sync with [`make_sst_options`].
fn aligned_options_string(
    table_layout: TableLayout,
    block_size: usize,
    bloom_bits_per_key: i32,
    use_data_block_hash_index: bool,
) -> String {
    // A non-positive bits-per-key disables the filter entirely.
    let use_bloom_filter = bloom_bits_per_key > 0;

    let mut table = format!("block_align=true;block_size={block_size};");
    if use_bloom_filter {
        // Full (not block-based) filter — mirrors
        // set_bloom_filter(bloom_bits_per_key, false).
        table.push_str(&format!(
            "filter_policy=bloomfilter:{bloom_bits_per_key}:false;"
        ));
    }
    match table_layout {
        TableLayout::Partitioned => {
            table.push_str("index_type=kTwoLevelIndexSearch;metadata_block_size=4096;");
            if use_bloom_filter {
                table.push_str("partition_filters=true;");
            }
        }
        TableLayout::Unpartitioned => {
            table.push_str("index_type=kBinarySearch;partition_filters=false;");
        }
    }
    if use_data_block_hash_index {
        table.push_str(
            "data_block_index_type=kDataBlockBinaryAndHash;data_block_hash_table_util_ratio=0.75;",
        );
    }
    format!("compression=kNoCompression;block_based_table_factory={{{table}}}")
}

/// Generate a deterministic value for a given key index.
///
/// Uses a per-key seed derived from the base seed and key index, so values
/// can be regenerated without storing them all in memory.
fn generate_value_for_key(
    base_seed: u64,
    key_idx: u64,
    value_format: ValueFormat,
    value_size: Option<u32>,
) -> Vec<u8> {
    // Mix base_seed and key_idx to produce a unique per-key seed.
    // Uses a multiply-xorshift mix to avoid correlated seeds.
    let mixed = base_seed
        .wrapping_add(key_idx)
        .wrapping_mul(0x9E3779B97F4A7C15); // Fibonacci hashing constant
    let per_key_seed = mixed ^ (mixed >> 27);
    let mut rng = Rng::new(if per_key_seed == 0 { 1 } else { per_key_seed });

    match value_format {
        ValueFormat::RandomBytes => {
            let value_len = match value_size {
                Some(size) => size as usize,
                None => 32 + (rng.next_u64() % 96) as usize,
            };
            rng.next_bytes(value_len)
        }
        ValueFormat::Ycsb => generate_ycsb_value(&mut rng, value_size),
        ValueFormat::YcsbCompressible => generate_ycsb_compressible_value(&mut rng, value_size),
    }
}

/// Writer backend for SST generation: the stock `SstFileWriter`, or the
/// C-API-backed writer when `block_align` is requested (see `aligned_sst`
/// for why the stock writer cannot produce aligned files).
enum ChunkWriter<'a> {
    Plain(SstFileWriter<'a>),
    Aligned(aligned_sst::AlignedSstWriter),
}

impl ChunkWriter<'_> {
    fn open(&mut self, path: &Path) -> Result<()> {
        match self {
            Self::Plain(writer) => writer
                .open(path)
                .context("Failed to open SST file for writing"),
            Self::Aligned(writer) => writer.open(path),
        }
    }

    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        match self {
            Self::Plain(writer) => writer.put(key, value).map_err(Into::into),
            Self::Aligned(writer) => writer.put(key, value),
        }
    }

    fn finish(&mut self) -> Result<()> {
        match self {
            Self::Plain(writer) => writer.finish().context("Failed to finish SST file"),
            Self::Aligned(writer) => writer.finish(),
        }
    }

    fn file_size(&self) -> u64 {
        match self {
            Self::Plain(writer) => writer.file_size(),
            Self::Aligned(writer) => writer.file_size(),
        }
    }
}

/// Validate the block_align/compression combination and build the inputs a
/// [`ChunkWriter`] is created from: typed `Options` for the stock writer, or
/// an options string for the aligned one. RocksDB rejects aligned compressed
/// tables at build time; failing here gives a clearer error.
fn make_writer_config(
    block_align: bool,
    compression: &CompressionConfig,
    table_layout: TableLayout,
    block_size: usize,
    bloom_bits_per_key: i32,
    use_data_block_hash_index: bool,
) -> Result<(Option<rocksdb::Options>, Option<String>)> {
    if !block_align {
        return Ok((
            Some(make_sst_options(
                compression,
                table_layout,
                block_size,
                bloom_bits_per_key,
                use_data_block_hash_index,
            )),
            None,
        ));
    }
    if !matches!(compression.compression_type, DBCompressionType::None) {
        return Err(anyhow!(
            "block_align requires compression=none: RocksDB rejects block-aligned compressed tables"
        ));
    }
    Ok((
        None,
        Some(aligned_options_string(
            table_layout,
            block_size,
            bloom_bits_per_key,
            use_data_block_hash_index,
        )),
    ))
}

fn create_chunk_writer<'a>(
    opts: &'a Option<rocksdb::Options>,
    aligned_options: &Option<String>,
) -> Result<ChunkWriter<'a>> {
    match (opts, aligned_options) {
        (Some(opts), None) => Ok(ChunkWriter::Plain(SstFileWriter::create(opts))),
        (None, Some(options_string)) => Ok(ChunkWriter::Aligned(
            aligned_sst::AlignedSstWriter::create(options_string)?,
        )),
        _ => unreachable!("make_writer_config returns exactly one backend"),
    }
}

/// Write a chunk of sorted keys to one or more SST files.
///
/// Each chunk is written by a single thread, producing SST files with
/// sequential names based on chunk_idx. Files are split when they reach
/// TARGET_FILE_SIZE (or MAX_UNCOMPRESSED_BUFFER for dictionary compression).
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn write_sst_chunk(
    output_dir: &Path,
    keyspace: &str,
    file_type: &str,
    chunk_idx: usize,
    key_indices: &[u64],
    seed: u64,
    compression: &CompressionConfig,
    target_sst_size: u64,
    value_format: ValueFormat,
    value_size: Option<u32>,
    table_layout: TableLayout,
    block_size: usize,
    bloom_bits_per_key: i32,
    use_data_block_hash_index: bool,
    block_align: bool,
    skip_expected_data: bool,
) -> Result<(Vec<FileInfo>, BTreeMap<String, Vec<u8>>)> {
    let (opts, aligned_options) = make_writer_config(
        block_align,
        compression,
        table_layout,
        block_size,
        bloom_bits_per_key,
        use_data_block_hash_index,
    )?;
    let mut file_infos: Vec<FileInfo> = Vec::new();
    let mut data: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    // Use chunk_idx * 1000 as base file index to avoid collisions between chunks
    let mut file_sub_idx = 0u32;
    let mut keys_in_file = 0usize;
    let mut uncompressed_bytes: u64 = 0;
    let mut compression_ratio: Option<f64> = None;

    let mut sst_path = output_dir.join(format!(
        "{}-{:04}-{:04}.sst",
        file_type, chunk_idx, file_sub_idx
    ));
    let mut writer = create_chunk_writer(&opts, &aligned_options)?;
    writer.open(&sst_path)?;

    for key_num in key_indices {
        let raw_key = key_num.to_string();
        let value = generate_value_for_key(seed, *key_num, value_format, value_size);

        uncompressed_bytes += raw_key.len() as u64 + value.len() as u64;

        writer.put(raw_key.as_bytes(), &value)?;

        if !skip_expected_data {
            let full_key = format!("{}:{}", keyspace, key_num);
            data.insert(full_key, value);
        }

        keys_in_file += 1;

        // Decide when to split based on learned compression ratio or safety cap
        let should_split = match compression_ratio {
            Some(ratio) => (uncompressed_bytes as f64 * ratio) as u64 >= target_sst_size,
            None => uncompressed_bytes >= MAX_UNCOMPRESSED_BUFFER,
        };

        if should_split {
            writer.finish()?;

            let compressed_size = writer.file_size();
            let observed_ratio = compressed_size as f64 / uncompressed_bytes as f64;
            compression_ratio = Some(match compression_ratio {
                Some(prev) => prev * 0.7 + observed_ratio * 0.3,
                None => observed_ratio,
            });

            file_infos.push(file_info_for_sst(&sst_path)?);

            file_sub_idx += 1;
            sst_path = output_dir.join(format!(
                "{}-{:04}-{:04}.sst",
                file_type, chunk_idx, file_sub_idx
            ));
            writer = create_chunk_writer(&opts, &aligned_options)?;
            writer.open(&sst_path)?;
            keys_in_file = 0;
            uncompressed_bytes = 0;
        }
    }

    // Finish the last file (only if it has entries)
    if keys_in_file > 0 {
        writer.finish()?;
        file_infos.push(file_info_for_sst(&sst_path)?);
    }

    Ok((file_infos, data))
}

/// Generate SST files and return file info plus the key-value data.
///
/// Uses a two-pass approach to avoid holding all values in memory:
/// 1. Collect key indices that fall in the slot range (8 bytes each).
/// 2. Sort by string representation for SST lexicographic ordering.
/// 3. Write to SST files, regenerating values on-the-fly from per-key seeds.
///
/// Produces multiple ~64MB SST files per shard, matching the spark writer's
/// target file size. Keys are sorted lexicographically across files.
#[allow(clippy::type_complexity, clippy::too_many_arguments)]
pub fn generate_sst_files_with_data(
    output_dir: &Path,
    keyspace: &str,
    num_keys: u64,
    start_slot: u16,
    end_slot: u16,
    seed: u64,
    file_type: &str,
    compression: &CompressionConfig,
    target_sst_size: u64,
    value_format: ValueFormat,
    value_size: Option<u32>,
    table_layout: TableLayout,
    block_size: usize,
    bloom_bits_per_key: i32,
    use_data_block_hash_index: bool,
    block_align: bool,
    skip_expected_data: bool,
) -> Result<(Vec<FileInfo>, BTreeMap<String, Vec<u8>>)> {
    let mut data: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    // Check if this shard covers the full slot range (true for single-shard configs).
    let full_slot_range = start_slot == 0 && end_slot >= 16383;

    let t0 = Instant::now();

    let mut key_indices: Vec<u64> = if full_slot_range {
        // Fast path: every key hashes to this shard, so skip format!() + compute_slot()
        // entirely. Generate keys 0..num_keys directly in lexicographic string order
        // via decimal trie DFS — O(n) with zero allocations, no sort needed.
        generate_keys_in_lex_order(num_keys)
    } else {
        // Multi-shard: scan key space in parallel, filter by slot range.
        let scan_limit = num_keys * 100;
        let chunk_size = 100_000u64;
        let ranges: Vec<(u64, u64)> = (0..scan_limit)
            .step_by(chunk_size as usize)
            .map(|start| (start, (start + chunk_size).min(scan_limit)))
            .collect();

        let mut per_chunk: Vec<Vec<u64>> = Vec::with_capacity(ranges.len());
        for (range_start, range_end) in ranges {
            let mut indices = Vec::new();
            // Reuse a single buffer to avoid per-key allocation
            let mut key_buf = format!("{}:", keyspace);
            let prefix_len = key_buf.len();
            for idx in range_start..range_end {
                key_buf.truncate(prefix_len);
                write!(key_buf, "{}", idx).unwrap();
                let slot = compute_slot(key_buf.as_bytes());
                if slot >= start_slot && slot <= end_slot {
                    indices.push(idx);
                }
            }
            per_chunk.push(indices);
        }

        let mut all_indices: Vec<u64> = per_chunk.into_iter().flatten().collect();
        all_indices.truncate(num_keys as usize);
        all_indices
    };

    // Phase 2: Sort by string representation for SST lexicographic ordering.
    // The fast path (DFS) already produces lex order; only multi-shard needs sorting.
    if !full_slot_range {
        key_indices.sort_by_cached_key(u64::to_string);
    }

    let key_gen_elapsed = t0.elapsed();
    eprintln!(
        "  [shard slots {}-{}] {} keys collected/sorted in {:.2}s{}",
        start_slot,
        end_slot,
        key_indices.len(),
        key_gen_elapsed.as_secs_f64(),
        if full_slot_range {
            " (fast path: lex-order DFS)"
        } else {
            ""
        }
    );

    // Phase 3: Write sorted entries for this slot-group.
    // We intentionally keep this single-threaded per slot-group so we minimize
    // SST file count (ideally one SST per slot-group with a large target size).
    let t1 = Instant::now();
    let chunk_results: Vec<Result<(Vec<FileInfo>, BTreeMap<String, Vec<u8>>)>> =
        vec![write_sst_chunk(
            output_dir,
            keyspace,
            file_type,
            0,
            &key_indices,
            seed,
            compression,
            target_sst_size,
            value_format,
            value_size,
            table_layout,
            block_size,
            bloom_bits_per_key,
            use_data_block_hash_index,
            block_align,
            skip_expected_data,
        )];

    let write_elapsed = t1.elapsed();

    // Collect results
    let mut file_infos: Vec<FileInfo> = Vec::new();
    for result in chunk_results {
        let (chunk_files, chunk_data) = result?;
        file_infos.extend(chunk_files);
        data.extend(chunk_data);
    }

    let total_bytes: u64 = file_infos.iter().map(|f| f.size_bytes).sum();
    let throughput_mb = total_bytes as f64 / (1024.0 * 1024.0) / write_elapsed.as_secs_f64();
    eprintln!(
        "  [shard slots {}-{}] wrote {:.2} GB across {} files in {} chunks in {:.2}s ({:.0} MB/s) (includes SHA256 checksum I/O)",
        start_slot,
        end_slot,
        total_bytes as f64 / (1024.0 * 1024.0 * 1024.0),
        file_infos.len(),
        1,
        write_elapsed.as_secs_f64(),
        throughput_mb,
    );

    Ok((file_infos, data))
}

/// Generate a successor complete snapshot on top of existing base data.
///
/// Slot groups touched by the update are rebuilt as one complete SST holding
/// the group's full post-update key set (overrides applied, additions
/// included, deletions omitted). Untouched slot groups carry their existing
/// base files forward unchanged (same URLs, same checksums), so consumers
/// that dedupe downloads by checksum only fetch the rebuilt groups.
///
/// Requires `base` to carry expected data (`skip_expected_data: false`) —
/// rebuilding a group needs its full key set.
pub fn generate_snapshot_update(
    output_dir: &Path,
    base: &GeneratedTestData,
    config: &SnapshotUpdateConfig,
    new_version: &str,
) -> Result<GeneratedSnapshotUpdate> {
    let keyspace = &base.manifest.keyspace;
    let keyspace_dir = output_dir.join(keyspace);
    let manifests_dir = output_dir.join("manifests");

    let mut rng = Rng::new(config.seed);

    // Group update operations by slot-group index. Overrides and additions
    // share one loop: their handling is identical, and chaining preserves the
    // RNG draw order.
    let mut slot_group_entries: BTreeMap<usize, BTreeMap<String, UpdateEntry>> = BTreeMap::new();

    let route = |idx: u64| {
        let full_key = format!("{}:{}", keyspace, idx);
        find_slot_group_for_slot(
            compute_slot(full_key.as_bytes()),
            &base.manifest.slot_groups,
        )
    };

    for &idx in config
        .override_key_indices
        .iter()
        .chain(&config.new_key_indices)
    {
        let value_len = 32 + (rng.next_u64() % 96) as usize;
        let value = rng.next_bytes(value_len);
        slot_group_entries
            .entry(route(idx))
            .or_default()
            .insert(idx.to_string(), UpdateEntry::Put(value));
    }

    for &idx in &config.delete_key_indices {
        slot_group_entries
            .entry(route(idx))
            .or_default()
            .insert(idx.to_string(), UpdateEntry::Delete);
    }

    if !slot_group_entries.is_empty() && base.expected_data.is_empty() {
        return Err(anyhow!(
            "generate_snapshot_update requires base expected data \
             (generate the base with skip_expected_data: false)"
        ));
    }

    // Bucket the base's key set by slot group so touched groups can be
    // rebuilt as complete snapshots. Untouched groups carry their files
    // forward unchanged, so only touched groups are materialized.
    let prefix = format!("{keyspace}:");
    let mut base_keys_per_group: BTreeMap<usize, BTreeMap<String, Vec<u8>>> = BTreeMap::new();
    for (full_key, value) in &base.expected_data {
        let raw_key = full_key.strip_prefix(&prefix).ok_or_else(|| {
            anyhow!("expected data key {full_key:?} is not prefixed with {prefix:?}")
        })?;
        let slot_group_idx = find_slot_group_for_slot(
            compute_slot(full_key.as_bytes()),
            &base.manifest.slot_groups,
        );
        if !slot_group_entries.contains_key(&slot_group_idx) {
            continue;
        }
        base_keys_per_group
            .entry(slot_group_idx)
            .or_default()
            .insert(raw_key.to_string(), value.clone());
    }

    // Build new slot groups: rebuild touched groups, carry the rest forward.
    let mut new_slot_groups: Vec<SlotGroupSpec> = Vec::new();

    for (slot_group_idx, slot_group) in base.manifest.slot_groups.iter().enumerate() {
        let mut new_slot_group = slot_group.clone();

        if let Some(entries) = slot_group_entries.get(&slot_group_idx) {
            // Full post-update key set for this group. BTreeMap keeps the
            // lexicographic order the SST writer requires.
            let mut group_keys = base_keys_per_group
                .remove(&slot_group_idx)
                .unwrap_or_default();
            for (raw_key, entry) in entries {
                match entry {
                    UpdateEntry::Put(value) => {
                        group_keys.insert(raw_key.clone(), value.clone());
                    }
                    UpdateEntry::Delete => {
                        group_keys.remove(raw_key);
                    }
                }
            }

            if group_keys.is_empty() {
                // Every key in this group was deleted — the snapshot simply
                // has no file for it (SST files cannot be empty).
                new_slot_group.base = Vec::new();
            } else {
                let group_dir =
                    keyspace_dir.join(slot_group_name(slot_group.start_slot, slot_group.end_slot));
                fs::create_dir_all(&group_dir).context("Failed to create slot group directory")?;

                let sst_path = group_dir.join(format!("snapshot-{new_version}.sst"));
                let (opts, aligned_options) = make_writer_config(
                    base.config.block_align,
                    &base.config.compression,
                    base.config.table_layout,
                    base.config.block_size,
                    base.config.bloom_bits_per_key,
                    base.config.use_data_block_hash_index,
                )?;
                let mut writer = create_chunk_writer(&opts, &aligned_options)?;
                writer
                    .open(&sst_path)
                    .context("Failed to open snapshot SST")?;
                for (raw_key, value) in &group_keys {
                    writer.put(raw_key.as_bytes(), value)?;
                }
                writer.finish().context("Failed to finish snapshot SST")?;

                let file_info = file_info_for_sst(&sst_path)?;
                new_slot_group.base = vec![file_info];
            }
        }

        new_slot_groups.push(new_slot_group);
    }

    // Create updated manifest with new version
    let manifest = KeyspaceManifest {
        keyspace: keyspace.clone(),
        version: new_version.to_string(),
        remove: false,
        num_slot_groups: base.manifest.num_slot_groups,
        slot_groups: new_slot_groups,
        stale_after_secs: None,
    };

    let manifest_path = manifests_dir.join(format!("{}.json", keyspace));
    let manifest_json = manifest.to_json().context("Failed to serialize manifest")?;
    fs::write(&manifest_path, &manifest_json).context("Failed to write manifest")?;

    // Compute merged expected data
    let mut expected_data = base.expected_data.clone();
    let mut deleted_keys = Vec::new();

    for entries in slot_group_entries.values() {
        for (raw_key, entry) in entries {
            let full_key = format!("{}:{}", keyspace, raw_key);
            match entry {
                UpdateEntry::Put(value) => {
                    expected_data.insert(full_key, value.clone());
                }
                UpdateEntry::Delete => {
                    expected_data.remove(&full_key);
                    deleted_keys.push(full_key);
                }
            }
        }
    }

    Ok(GeneratedSnapshotUpdate {
        manifest,
        manifest_path,
        expected_data,
        deleted_keys,
    })
}

/// Find which slot group a hash slot belongs to.
fn find_slot_group_for_slot(slot: u16, slot_groups: &[SlotGroupSpec]) -> usize {
    for (idx, slot_group) in slot_groups.iter().enumerate() {
        if slot_group.contains_slot(slot) {
            return idx;
        }
    }
    0
}
#[cfg(test)]
mod tests;
