//! Generic async SST reader — building blocks for `brr-sstdb`.
//!
//! `SstReader<R: BlockReader>` handles single-file parsing:
//! 1. Parse footer → get metaindex → get index handle
//! 2. Pin ALL index blocks in memory (top-level + partitions)
//! 3. Expose index entries, bloom filters, and block I/O for the store

use std::collections::HashMap;

use bytes::Bytes;
use tracing::{debug, warn};

use crate::block::Block;
use crate::block_metrics::{record_block_read, CacheOutcome};
use crate::block_reader::BlockReader;
use crate::bloom::{BloomFilter, CompatBloomFilter, PartitionBloomFilter, SstBloomFilter};
use crate::checksum;
use crate::coding::decode_footer;
use crate::compression;
use crate::error::{Error, Result};
use crate::format::{
    BlockHandle, CompressionType, Footer, BLOCK_TRAILER_LEN, COMPRESSION_DICT_BLOCK_NAME,
    FOOTER_LEN, FULL_FILTER_BLOCK_NAME, INDEX_BLOCK_NAME, INDEX_TYPE_PROPERTY,
    INDEX_TYPE_TWO_LEVEL, PARTITIONED_FILTER_BLOCK_NAME, PROPERTIES_BLOCK_NAME,
    RANGE_DEL_BLOCK_NAME,
};
use crate::internal_key::extract_user_key;

/// Generic SST reader parameterized by block I/O strategy.
///
/// All index blocks (top-level + partition) are pinned in memory at open time.
/// Exposes building-block APIs for `brr-sstdb`: index extraction,
/// bloom filters, block I/O, and key range metadata.
pub struct SstReader<R: BlockReader> {
    reader: R,
    footer: Footer,
    /// Top-level index block (pinned, maps keys → partition handles).
    top_index: Block,
    /// Partition index blocks (pinned, map keys → data block handles).
    /// Keyed by the partition's block offset for O(1) lookup after the
    /// top-level seek returns a handle.
    /// Consumed by `take_data_block_entries()`.
    partition_indexes: HashMap<u64, Block>,
    /// Pre-digested Zstd compression dictionary, if present in the metaindex.
    prepared_dict: Option<compression::PreparedDict>,
    /// Bloom filter for point lookups, if present in the metaindex.
    bloom_filter: Option<SstBloomFilter>,
    /// True if the properties block reports any deletion entries.
    has_tombstones: bool,
    /// Index-value encoding of this file (see `PropertiesMetadata`); reused
    /// when re-reading the filter partition index after open.
    index_value_is_delta_encoded: bool,
    /// Exact smallest user key in this SST.
    min_user_key: Vec<u8>,
    /// Exact largest user key in this SST.
    max_user_key: Vec<u8>,
}

#[derive(Debug)]
struct PropertiesMetadata {
    has_tombstones: bool,
    is_partitioned_index: bool,
    index_values_include_first_key: bool,
    /// `rocksdb.index.key.is.user.key`: when false (or absent, as in files
    /// predating the property), index keys — including the filter partition
    /// index keys — are internal keys carrying an 8-byte trailer.
    index_key_is_user_key: bool,
    /// `rocksdb.index.value.is.delta.encoded`: RocksDB delta-encodes index
    /// values for format_version >= 4 unless `block_align` is set (padding
    /// gaps make handle deltas unrepresentable). Absent means not
    /// delta-encoded, matching RocksDB's `TableProperties` default.
    index_value_is_delta_encoded: bool,
    prefix_extractor_name: Option<String>,
    whole_key_filtering: bool,
    filter_policy_name: Option<String>,
}

impl<R: BlockReader> SstReader<R> {
    /// Open an SST file, pinning all index blocks and bloom filters in memory.
    ///
    /// Reads: footer, metaindex (v6), top-level index, and every partition
    /// index block. After this returns, only data block reads require I/O.
    pub async fn open(reader: R) -> Result<Self> {
        Self::open_with_filters(reader, true).await
    }

    /// Open an SST file, optionally skipping bloom filter loading.
    ///
    /// With `load_filters = false` no filter block is read at all — filter
    /// blocks are neither checksum-verified nor parsed, and
    /// `take_bloom_filter()` yields `None`, exactly as if the file carried no
    /// filter. Property-driven filter validation (Ribbon policy names,
    /// prefix-only filters) still runs either way; only content-driven
    /// detection (e.g. a Ribbon filter behind a stale or missing policy
    /// property) requires parsing and is skipped.
    pub async fn open_with_filters(reader: R, load_filters: bool) -> Result<Self> {
        let file_size = reader.file_size();
        if file_size < FOOTER_LEN as u64 {
            return Err(Error::Format(format!(
                "file too small for footer: {file_size} bytes"
            )));
        }

        // Read footer
        let footer_offset = file_size - FOOTER_LEN as u64;
        let footer_data = reader
            .read_exact_at(footer_offset, FOOTER_LEN)
            .await
            .map_err(Error::Io)?;
        let mut footer = decode_footer(&footer_data, footer_offset)?;

        // Read metaindex block to find index handle (v6+), compression dict, and range deletes
        let metaindex_data =
            read_and_verify_block(&reader, &footer, footer.metaindex_handle, None, true).await?;
        let metaindex = Block::new(metaindex_data)?;

        // For format_version >= 6, index handle is in the metaindex block
        if footer.index_handle.is_null() {
            match metaindex.seek_block_handle_raw(INDEX_BLOCK_NAME)? {
                Some(handle) => footer.index_handle = handle,
                None => {
                    return Err(Error::Format(
                        "metaindex does not contain 'rocksdb.index' entry".into(),
                    ))
                }
            }
        }

        // Load and pre-digest compression dictionary if present
        let prepared_dict = if let Some(dict_handle) =
            metaindex.seek_block_handle_raw(COMPRESSION_DICT_BLOCK_NAME)?
        {
            // Read through read_and_verify_block to verify checksum. The
            // dictionary is stored uncompressed, so decompression is a no-op.
            // No dict param here — this IS the dictionary being loaded.
            let dict_data =
                read_and_verify_block(&reader, &footer, dict_handle, None, true).await?;
            Some(compression::PreparedDict::new(&dict_data))
        } else {
            None
        };

        // Reject SSTs with range deletions (would silently produce phantom data)
        if metaindex
            .seek_block_handle_raw(RANGE_DEL_BLOCK_NAME)?
            .is_some()
        {
            return Err(Error::RangeDeletionsNotSupported);
        }

        // Validate comparator and extract properties from the properties block
        let mut has_tombstones = false;
        let mut is_partitioned_index = false;
        let mut index_values_include_first_key = false;
        let mut index_key_is_user_key = false;
        let mut index_value_is_delta_encoded = false;
        let mut prefix_extractor_name = None;
        let mut whole_key_filtering = true;
        let mut filter_policy_name = None;
        if let Some(props_handle) = metaindex.seek_block_handle_raw(PROPERTIES_BLOCK_NAME)? {
            let props_data =
                read_and_verify_block(&reader, &footer, props_handle, None, true).await?;
            let props_block = Block::new(props_data)?;
            let props = parse_properties_block(&props_block)?;
            has_tombstones = props.has_tombstones;
            is_partitioned_index = props.is_partitioned_index;
            index_values_include_first_key = props.index_values_include_first_key;
            index_key_is_user_key = props.index_key_is_user_key;
            index_value_is_delta_encoded = props.index_value_is_delta_encoded;
            prefix_extractor_name = props.prefix_extractor_name;
            whole_key_filtering = props.whole_key_filtering;
            filter_policy_name = props.filter_policy_name;
        }

        // Reject files whose index keys are internal keys (user key + 8-byte
        // trailer). RocksDB writes them whenever a user key spans a block
        // boundary — i.e. multi-version files, which brr's producer cannot
        // create and the read path does not support: index separators (data
        // and filter-partition alike) would be compared bytewise against bare
        // user keys and mis-route lookups into the wrong block or bloom
        // partition, silently reporting existing keys as absent.
        if !index_key_is_user_key {
            return Err(Error::Format(
                "index keys are internal keys (rocksdb.index.key.is.user.key is 0 or absent): \
                 multi-version SSTs are not supported"
                    .into(),
            ));
        }

        let has_partitioned_filter = metaindex.get_raw(PARTITIONED_FILTER_BLOCK_NAME)?.is_some();
        let has_full_filter = metaindex.get_raw(FULL_FILTER_BLOCK_NAME)?.is_some();
        if has_partitioned_filter || has_full_filter {
            if filter_policy_name
                .as_deref()
                .is_some_and(is_ribbon_filter_policy_name)
            {
                return Err(Error::Format("Ribbon filters not supported".into()));
            }
            validate_filter_properties(prefix_extractor_name.as_deref(), whole_key_filtering)?;
        }

        // Read and parse top-level index block.
        let top_index_data =
            read_and_verify_block(&reader, &footer, footer.index_handle, None, true).await?;
        let top_index = if index_values_include_first_key {
            Block::new_index_with_first_key(top_index_data, index_value_is_delta_encoded)?
        } else {
            Block::new_index(top_index_data, index_value_is_delta_encoded)?
        };

        // Load bloom filter if present (partitioned first, then full). When
        // filter loading is opted out, leave it as None so the read path
        // behaves as if the file carried no filter.
        let bloom_filter = if !load_filters {
            None
        } else if let Some(handle) = metaindex.get_raw(PARTITIONED_FILTER_BLOCK_NAME)? {
            let (filter_index_handle, _) = crate::coding::decode_block_handle(&handle)?;
            match read_and_verify_block(&reader, &footer, filter_index_handle, None, true).await {
                Ok(filter_index_data) => {
                    match Block::new_index(filter_index_data, index_value_is_delta_encoded) {
                        Ok(filter_index) => {
                            let entries = filter_index.all_keyed_block_handles()?;
                            // We intentionally do NOT compare filter index
                            // separators against the top-level data index
                            // separators.  RocksDB builds those two indexes
                            // independently and the shortened separator keys can
                            // legitimately differ.  Corruption is caught by block
                            // checksums, not cross-index validation.
                            let mut partitions = Vec::with_capacity(entries.len());
                            for (sep_key, part_handle) in entries {
                                let compat = match read_and_verify_block(
                                    &reader,
                                    &footer,
                                    part_handle,
                                    None,
                                    true,
                                )
                                .await
                                {
                                    Ok(part_data) => {
                                        match BloomFilter::from_block_rocksdb_compatible(part_data)
                                        {
                                            Ok(compat) => compat,
                                            Err(Error::Format(message))
                                                if message
                                                    .contains("Ribbon filters not supported") =>
                                            {
                                                return Err(Error::Format(message));
                                            }
                                            Err(err) => {
                                                warn!(
                                                    file_id = reader.file_id(),
                                                    error = ?err,
                                                    "failed to parse partitioned bloom block; using always-true bloom filter for this partition"
                                                );
                                                CompatBloomFilter::AlwaysTrue(format!(
                                                "failed to parse partitioned bloom block: {err}"
                                            ))
                                            }
                                        }
                                    }
                                    Err(err) => {
                                        warn!(
                                            file_id = reader.file_id(),
                                            error = ?err,
                                            "failed to read partitioned bloom block; using always-true bloom filter for this partition"
                                        );
                                        CompatBloomFilter::AlwaysTrue(format!(
                                            "failed to read partitioned bloom block: {err}"
                                        ))
                                    }
                                };
                                match compat {
                                    CompatBloomFilter::Parsed(filter) => {
                                        partitions
                                            .push((sep_key, PartitionBloomFilter::Parsed(filter)));
                                    }
                                    CompatBloomFilter::AlwaysFalse(reason) => {
                                        // A too-short filter block means we
                                        // cannot determine membership — be
                                        // conservative to avoid false negatives.
                                        warn!(
                                        file_id = reader.file_id(),
                                        reason,
                                        "partitioned bloom block too short; using always-true bloom filter for this partition"
                                    );
                                        partitions
                                            .push((sep_key, PartitionBloomFilter::AlwaysTrue));
                                    }
                                    CompatBloomFilter::AlwaysTrue(reason) => {
                                        warn!(
                                        file_id = reader.file_id(),
                                        reason,
                                        "invalid partitioned bloom metadata; using always-true bloom filter for this partition"
                                    );
                                        partitions
                                            .push((sep_key, PartitionBloomFilter::AlwaysTrue));
                                    }
                                }
                            }
                            Some(SstBloomFilter::partitioned(partitions))
                        }
                        Err(err) => {
                            warn!(
                                file_id = reader.file_id(),
                                error = ?err,
                                "failed to parse partitioned filter index block; falling back to always-true bloom filter"
                            );
                            Some(SstBloomFilter::always_true())
                        }
                    }
                }
                Err(err) => {
                    warn!(
                        file_id = reader.file_id(),
                        error = ?err,
                        "failed to read partitioned filter index block; falling back to always-true bloom filter"
                    );
                    Some(SstBloomFilter::always_true())
                }
            }
        } else if let Some(handle) = metaindex.get_raw(FULL_FILTER_BLOCK_NAME)? {
            let (filter_handle, _) = crate::coding::decode_block_handle(&handle)?;
            let compat = match read_and_verify_block(&reader, &footer, filter_handle, None, true)
                .await
            {
                Ok(filter_data) => match BloomFilter::from_block_rocksdb_compatible(filter_data) {
                    Ok(compat) => compat,
                    Err(Error::Format(message))
                        if message.contains("Ribbon filters not supported") =>
                    {
                        return Err(Error::Format(message));
                    }
                    Err(err) => {
                        warn!(
                            file_id = reader.file_id(),
                            error = ?err,
                            "failed to parse full bloom block; falling back to always-true bloom filter"
                        );
                        CompatBloomFilter::AlwaysTrue(format!(
                            "failed to parse full bloom block: {err}"
                        ))
                    }
                },
                Err(err) => {
                    warn!(
                        file_id = reader.file_id(),
                        error = ?err,
                        "failed to read full bloom block; falling back to always-true bloom filter"
                    );
                    CompatBloomFilter::AlwaysTrue(format!("failed to read full bloom block: {err}"))
                }
            };
            match compat {
                CompatBloomFilter::Parsed(filter) => Some(SstBloomFilter::full(filter)),
                CompatBloomFilter::AlwaysFalse(reason) => {
                    warn!(
                        file_id = reader.file_id(),
                        reason,
                        "full bloom block too short; falling back to always-false bloom filter"
                    );
                    Some(SstBloomFilter::always_false())
                }
                CompatBloomFilter::AlwaysTrue(reason) => {
                    warn!(
                        file_id = reader.file_id(),
                        reason,
                        "invalid full bloom metadata; falling back to always-true bloom filter"
                    );
                    Some(SstBloomFilter::always_true())
                }
            }
        } else {
            None
        };

        // Load partition index blocks for two-level (partitioned) indexes.
        // For flat (BinarySearch) indexes, the top-level index points directly
        // to data blocks and no partition loading is needed.
        let partition_handles = top_index.all_block_handles()?;
        let mut partition_indexes = HashMap::new();

        if is_partitioned_index {
            partition_indexes.reserve(partition_handles.len());
            for handle in &partition_handles {
                let data = read_and_verify_block(&reader, &footer, *handle, None, true).await?;
                let block = Block::new_index(data, index_value_is_delta_encoded)?;
                partition_indexes.insert(handle.offset, block);
            }
        }

        // Compute exact file bounds from the first and last data blocks. We
        // cannot use top-level index separator keys here because they are only
        // routing sentinels, not exact SST smallest/largest user keys.
        let (min_user_key, max_user_key) = exact_user_key_bounds(
            &reader,
            &footer,
            &top_index,
            &partition_indexes,
            prepared_dict.as_ref(),
        )
        .await?;

        debug!(
            file_id = reader.file_id(),
            version = footer.version,
            partitions = partition_indexes.len(),
            has_dict = prepared_dict.is_some(),
            has_bloom = bloom_filter.is_some(),
            "opened SST file, all index blocks pinned"
        );

        Ok(Self {
            reader,
            footer,
            top_index,
            partition_indexes,
            prepared_dict,
            bloom_filter,
            has_tombstones,
            index_value_is_delta_encoded,
            min_user_key,
            max_user_key,
        })
    }

    /// Returns the exact (min_user_key, max_user_key) range for this SST file.
    pub fn key_range(&self) -> (&[u8], &[u8]) {
        (&self.min_user_key, &self.max_user_key)
    }

    /// Returns true if the properties block reports any deletion entries.
    pub fn has_tombstones(&self) -> bool {
        self.has_tombstones
    }

    /// Returns the parsed footer for this SST file.
    pub fn footer(&self) -> &Footer {
        &self.footer
    }

    /// Takes ownership of the prepared dictionary, leaving `None` in its place.
    pub fn take_prepared_dict(&mut self) -> Option<compression::PreparedDict> {
        self.prepared_dict.take()
    }

    /// Takes ownership of the bloom filter, leaving `None` in its place.
    pub fn take_bloom_filter(&mut self) -> Option<SstBloomFilter> {
        self.bloom_filter.take()
    }

    /// Returns the underlying block reader.
    pub fn reader(&self) -> &R {
        &self.reader
    }

    /// Extract all `(separator_key, BlockHandle)` pairs and free the index blocks.
    ///
    /// For two-level indexes: iterates each partition index block in order.
    /// For flat indexes: iterates the top-level index directly.
    /// Partition index blocks are freed after extraction to reduce memory.
    pub fn take_data_block_entries(&mut self) -> Result<Vec<(Vec<u8>, BlockHandle)>> {
        let partition_map = std::mem::take(&mut self.partition_indexes);

        if partition_map.is_empty() {
            // Flat index: top-level index points directly to data blocks
            self.top_index.all_keyed_block_handles()
        } else {
            // Two-level: iterate partition blocks in order defined by top_index
            let partition_handles = self.top_index.all_block_handles()?;
            let mut entries = Vec::new();
            for ph in &partition_handles {
                let block = partition_map.get(&ph.offset).ok_or_else(|| {
                    Error::Format(format!("partition at offset {} not pinned", ph.offset))
                })?;
                entries.extend(block.all_keyed_block_handles()?);
            }
            Ok(entries)
        }
        // partition_map dropped here — raw index blocks freed
    }

    /// Read and return the raw filter-block bodies carried by this SST — the
    /// decompressed, checksum-verified bytes [`SstBloomFilter::from_block`]
    /// consumes.
    ///
    /// Returns one entry for a full filter, one per partition for a partitioned
    /// filter, and an empty vec when the SST carries no bloom filter. The
    /// metaindex is re-read here rather than retained from `open`, so this is
    /// tooling-only (fuzz-seed dumping / introspection); the hot read path
    /// parses the filter once at open time (see [`Self::take_bloom_filter`]).
    pub async fn read_filter_blocks(&self) -> Result<Vec<Bytes>> {
        let metaindex_data = read_and_verify_block(
            &self.reader,
            &self.footer,
            self.footer.metaindex_handle,
            None,
            true,
        )
        .await?;
        let metaindex = Block::new(metaindex_data)?;

        // Partitioned filters store a filter-index handle whose entries each
        // point at one per-partition bloom block; full filters store the bloom
        // block handle directly. Match the open-time precedence.
        if let Some(handle) = metaindex.get_raw(PARTITIONED_FILTER_BLOCK_NAME)? {
            let (filter_index_handle, _) = crate::coding::decode_block_handle(&handle)?;
            let filter_index_data =
                read_and_verify_block(&self.reader, &self.footer, filter_index_handle, None, true)
                    .await?;
            let filter_index =
                Block::new_index(filter_index_data, self.index_value_is_delta_encoded)?;
            let entries = filter_index.all_keyed_block_handles()?;
            let mut blocks = Vec::with_capacity(entries.len());
            for (_sep_key, part_handle) in entries {
                blocks.push(
                    read_and_verify_block(&self.reader, &self.footer, part_handle, None, true)
                        .await?,
                );
            }
            Ok(blocks)
        } else if let Some(handle) = metaindex.get_raw(FULL_FILTER_BLOCK_NAME)? {
            let (filter_handle, _) = crate::coding::decode_block_handle(&handle)?;
            let body = read_and_verify_block(&self.reader, &self.footer, filter_handle, None, true)
                .await?;
            Ok(vec![body])
        } else {
            Ok(Vec::new())
        }
    }
}

fn first_and_last_data_block_handles(
    top_index: &Block,
    partition_indexes: &HashMap<u64, Block>,
) -> Result<(BlockHandle, BlockHandle)> {
    if partition_indexes.is_empty() {
        let handles = top_index.all_block_handles()?;
        let first = *handles
            .first()
            .ok_or_else(|| Error::Format("SST has no data blocks".into()))?;
        let last = *handles
            .last()
            .ok_or_else(|| Error::Format("SST has no data blocks".into()))?;
        return Ok((first, last));
    }

    let partition_handles = top_index.all_block_handles()?;
    let first_partition = partition_handles
        .first()
        .ok_or_else(|| Error::Format("SST has no partition index blocks".into()))?;
    let last_partition = partition_handles
        .last()
        .ok_or_else(|| Error::Format("SST has no partition index blocks".into()))?;

    let first_block = partition_indexes
        .get(&first_partition.offset)
        .ok_or_else(|| {
            Error::Format(format!(
                "partition at offset {} not pinned",
                first_partition.offset
            ))
        })?;
    let last_block = partition_indexes
        .get(&last_partition.offset)
        .ok_or_else(|| {
            Error::Format(format!(
                "partition at offset {} not pinned",
                last_partition.offset
            ))
        })?;

    let first_handles = first_block.all_block_handles()?;
    let last_handles = last_block.all_block_handles()?;

    let first = *first_handles
        .first()
        .ok_or_else(|| Error::Format("partition index has no data blocks".into()))?;
    let last = *last_handles
        .last()
        .ok_or_else(|| Error::Format("partition index has no data blocks".into()))?;

    Ok((first, last))
}

async fn exact_user_key_bounds<R: BlockReader>(
    reader: &R,
    footer: &Footer,
    top_index: &Block,
    partition_indexes: &HashMap<u64, Block>,
    dict: Option<&compression::PreparedDict>,
) -> Result<(Vec<u8>, Vec<u8>)> {
    let (first_handle, last_handle) =
        first_and_last_data_block_handles(top_index, partition_indexes)?;

    let first_data = read_and_verify_block(reader, footer, first_handle, dict, true).await?;
    let first_block = Block::new(first_data)?;
    let min_user_key = extract_user_key(first_block.first_key()?).to_vec();

    let last_data = read_and_verify_block(reader, footer, last_handle, dict, true).await?;
    let last_block = Block::new(last_data)?;
    let last_key = last_block.last_key()?;
    let max_user_key = extract_user_key(&last_key).to_vec();

    Ok((min_user_key, max_user_key))
}

/// Result of reading a raw block from disk: checksum-verified bytes and compression type.
#[derive(Clone)]
pub struct RawBlock {
    /// Raw block data (excluding the 5-byte trailer).
    pub data: Bytes,
    /// Compression type from the block trailer.
    pub compression: CompressionType,
}

/// Validate a block handle read from untrusted SST metadata and return the
/// number of bytes to read for the block (body + 5-byte trailer).
///
/// `handle.offset`/`handle.size` come straight from parsed index/metaindex
/// entries, so a corrupt or malicious file can make them arbitrarily large.
/// Without this guard `size + BLOCK_TRAILER_LEN` overflows `usize` (panics under
/// overflow checks, wraps in release) and an out-of-range handle would drive a
/// wild oversized read/allocation. Bounding the extent against the file size up
/// front makes every block-read entry point reject such handles cleanly.
fn block_read_len(handle: BlockHandle, file_size: u64) -> Result<usize> {
    let extent = handle
        .offset
        .checked_add(handle.size)
        .and_then(|end| end.checked_add(BLOCK_TRAILER_LEN as u64));
    match extent {
        // `size + trailer <= extent <= file_size`, so the `usize` add cannot
        // overflow on a 64-bit target once the extent is in range.
        Some(end) if end <= file_size => Ok(handle.size as usize + BLOCK_TRAILER_LEN),
        _ => Err(Error::Format(format!(
            "block handle out of bounds: offset={}, size={}, file_size={file_size}",
            handle.offset, handle.size
        ))),
    }
}

/// Read a block from disk and verify its checksum, but do NOT decompress.
///
/// On-disk layout: `[block_data (handle.size bytes)][compression_type: 1B][checksum: 4B]`
///
/// Returns the raw (possibly compressed) block data and its compression type.
/// Use this when you want to decompress with a reusable [`compression::DecompressContext`].
pub async fn read_raw_block<R: BlockReader>(
    reader: &R,
    footer: &Footer,
    handle: BlockHandle,
    verify_checksum: bool,
) -> Result<RawBlock> {
    let total_len = block_read_len(handle, reader.file_size())?;
    let raw = reader
        .read_exact_at(handle.offset, total_len)
        .await
        .map_err(Error::Io)?;

    let compression = verify_block_and_compression(
        &raw,
        handle.size as usize,
        footer,
        handle.offset,
        verify_checksum,
    )?;
    let data = raw.slice(..handle.size as usize);
    Ok(RawBlock { data, compression })
}

/// Verify a raw block's trailer checksum (when requested) and decode its
/// compression type. `raw` is laid out as
/// `[body (body_len)][compression: 1B][checksum: 4B]`. Shared by the owned
/// ([`read_raw_block`]) and borrowed ([`try_read_resident_block`]) paths.
fn verify_block_and_compression(
    raw: &[u8],
    body_len: usize,
    footer: &Footer,
    offset: u64,
    verify_checksum: bool,
) -> Result<CompressionType> {
    let compression_byte = raw[body_len];

    if verify_checksum {
        let stored_checksum = u32::from_le_bytes(raw[body_len + 1..].try_into().unwrap());

        if let Some(computed) =
            checksum::compute_checksum(&raw[..body_len + 1], footer.checksum_type)
        {
            let context_modifier =
                checksum::checksum_modifier_for_context(footer.base_context_checksum, offset);
            let expected = computed.wrapping_add(context_modifier);

            if expected != stored_checksum {
                return Err(Error::Checksum {
                    expected: stored_checksum,
                    actual: expected,
                });
            }
        }
    }

    CompressionType::from_byte(compression_byte)
}

/// Borrowed counterpart to [`read_raw_block`] for the mmap page-cache fast path.
///
/// When the block is resident (served from the page-cache-backed mmap), returns
/// a borrowed view of the block body plus its compression type — no I/O and no
/// allocation. The borrow is tied to `reader`; the caller must finish using it
/// synchronously. Returns `None` when the block is not resident, in which case
/// the caller should fall back to [`read_raw_block`].
pub fn try_read_resident_block<'r, R: BlockReader>(
    reader: &'r R,
    footer: &Footer,
    handle: BlockHandle,
    verify_checksum: bool,
) -> Option<Result<(&'r [u8], CompressionType)>> {
    let total_len = match block_read_len(handle, reader.file_size()) {
        Ok(len) => len,
        Err(e) => return Some(Err(e)),
    };
    let raw = reader.resident_slice(handle.offset, total_len)?;
    // Serving a resident block is a page-cache hit. The owned path records this
    // inside `UringBlockReader::read_exact_at`, which the borrowed path bypasses,
    // so record it here to keep `sst.block.read{result=hit}` and
    // `sst.block.size_bytes` live on the warm path. No `fetch` time: a resident
    // read is an untimed userspace borrow, exactly like the mmap-copy hit.
    record_block_read(total_len, None, CacheOutcome::Hit, true);
    let result = verify_block_and_compression(
        raw,
        handle.size as usize,
        footer,
        handle.offset,
        verify_checksum,
    )
    .map(|compression| (&raw[..handle.size as usize], compression));
    Some(result)
}

/// Read a block from the file, optionally verify checksum, and decompress.
///
/// On-disk layout: `[block_data (handle.size bytes)][compression_type: 1B][checksum: 4B]`
///
/// Pass `dict` for compressed blocks that use a [`compression::PreparedDict`].
/// Set `verify_checksum` to `false` to skip checksum verification on the
/// hot read path (data blocks). SST-open metadata reads should always verify.
///
/// Returns `Bytes` so callers can sub-slice without copying.
pub async fn read_and_verify_block<R: BlockReader>(
    reader: &R,
    footer: &Footer,
    handle: BlockHandle,
    dict: Option<&compression::PreparedDict>,
    verify_checksum: bool,
) -> Result<Bytes> {
    let raw = read_raw_block(reader, footer, handle, verify_checksum).await?;
    match raw.compression {
        CompressionType::None => Ok(raw.data),
        _ => {
            let decompressed = compression::decompress(&raw.data, raw.compression, dict)?;
            Ok(Bytes::from(decompressed))
        }
    }
}

fn parse_properties_block(props_block: &Block) -> Result<PropertiesMetadata> {
    if let Some(comparator_value) = props_block.get_raw(b"rocksdb.comparator")? {
        let comparator = String::from_utf8_lossy(&comparator_value);
        if comparator != "leveldb.BytewiseComparator" {
            return Err(Error::Format(format!(
                "unsupported comparator: {comparator} (only leveldb.BytewiseComparator is supported)"
            )));
        }
    }

    let prefix_extractor_name = props_block
        .get_raw(b"rocksdb.prefix.extractor.name")?
        .filter(|value| !value.is_empty())
        .map(|value| String::from_utf8_lossy(&value).into_owned());
    let filter_policy_name = props_block
        .get_raw(b"rocksdb.filter.policy")?
        .filter(|value| !value.is_empty())
        .map(|value| String::from_utf8_lossy(&value).into_owned());
    let whole_key_filtering = !matches!(
        props_block.get_raw(b"rocksdb.block.based.table.whole.key.filtering")?,
        Some(value) if value == b"0"
    );
    let mut has_tombstones = false;
    if let Some(del_bytes) = props_block.get_raw(b"rocksdb.deleted.keys")? {
        if !del_bytes.is_empty() {
            let (count, _) = crate::coding::decode_varint64(&del_bytes)?;
            has_tombstones = count > 0;
        }
    }

    // Varint64 flag; RocksDB treats a missing property as 0 (index keys are
    // internal keys), matching files written before the user-key optimization
    // existed.
    let mut index_key_is_user_key = false;
    if let Some(flag_bytes) = props_block.get_raw(b"rocksdb.index.key.is.user.key")? {
        if !flag_bytes.is_empty() {
            let (flag, _) = crate::coding::decode_varint64(&flag_bytes)?;
            index_key_is_user_key = flag != 0;
        }
    }

    // Varint64 flag; RocksDB treats a missing property as 0 (index values
    // are not delta-encoded), matching files written before format_version 4
    // and — the case brr actually meets — block-aligned tables, where
    // padding gaps between data blocks make handle deltas unrepresentable
    // and RocksDB falls back to plain (3-varint) index entries.
    let mut index_value_is_delta_encoded = false;
    if let Some(flag_bytes) = props_block.get_raw(b"rocksdb.index.value.is.delta.encoded")? {
        if !flag_bytes.is_empty() {
            let (flag, _) = crate::coding::decode_varint64(&flag_bytes)?;
            index_value_is_delta_encoded = flag != 0;
        }
    }

    let mut is_partitioned_index = false;
    let mut index_values_include_first_key = false;
    if let Some(idx_type_bytes) = props_block.get_raw(INDEX_TYPE_PROPERTY)? {
        if idx_type_bytes.len() < 4 {
            return Err(Error::Format(
                "malformed index type property: expected fixed32".into(),
            ));
        }
        let idx_type = u32::from_le_bytes(idx_type_bytes[..4].try_into().unwrap());
        match idx_type {
            0 => is_partitioned_index = false,
            INDEX_TYPE_TWO_LEVEL => is_partitioned_index = true,
            1 => return Err(Error::Format("unsupported index type: HashSearch".into())),
            3 => {
                is_partitioned_index = false;
                index_values_include_first_key = true;
            }
            other => return Err(Error::Format(format!("unsupported index type: {other}"))),
        }
    }

    Ok(PropertiesMetadata {
        has_tombstones,
        is_partitioned_index,
        index_values_include_first_key,
        index_key_is_user_key,
        index_value_is_delta_encoded,
        prefix_extractor_name,
        whole_key_filtering,
        filter_policy_name,
    })
}

fn is_ribbon_filter_policy_name(name: &str) -> bool {
    let lowered = name.to_ascii_lowercase();
    lowered.starts_with("ribbonfilter")
        || lowered.starts_with("rocksdb.ribbonfilter")
        || lowered.starts_with("rocksdb.internal.standard128ribbonfilter")
}

fn validate_filter_properties(
    prefix_extractor_name: Option<&str>,
    whole_key_filtering: bool,
) -> Result<()> {
    if !whole_key_filtering
        && prefix_extractor_name.is_some_and(|name| name != "nullptr" && name != "rocksdb.Noop")
    {
        return Err(Error::Format(format!(
            "unsupported prefix-only bloom filter configuration: prefix_extractor={}",
            prefix_extractor_name.unwrap()
        )));
    }

    Ok(())
}

// The reader's async tests drive a Tokio runtime (and a couple build RocksDB
// fixtures), which Miri can't run — those carry #[cfg_attr(miri, ignore)]. The
// synchronous index-walker (first_and_last_data_block_handles,
// take_data_block_entries) and properties-block parser tests are pure Rust and
// run under Miri.
#[cfg(test)]
mod tests;
