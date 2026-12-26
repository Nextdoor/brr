//! RocksDB FastLocalBloom filter reader.
//!
//! Supports two metadata formats at the end of the filter block:
//!
//! **New format (RocksDB 8.x+, `raw_num_probes == -1`):**
//! `[data: len bytes][0xFF][sub_impl: 1B][block_and_probes: 1B][reserved: 2B]`
//! - `num_probes = block_and_probes & 0x1F`
//! - `num_lines = len / 64`
//!
//! **Legacy format (`raw_num_probes >= 1`):**
//! `[data: num_lines * line_bytes bytes][num_probes: u8][num_lines: u32 LE]`
//! where `line_bytes` is a power of two. `64` is the common case, but
//! RocksDB also accepts other cache-line sizes in legacy filters.
//!
//! Probe algorithm:
//! - New format uses XXH3_64bits (seed 0) and FastLocalBloom probing.
//! - Legacy format uses RocksDB's legacy 32-bit bloom hash and cache-line-local
//!   probing with a power-of-two cache-line size.

use bytes::Bytes;

use crate::error::{Error, Result};

#[cfg(not(miri))]
extern "C" {
    fn brr_xxph3_64(data: *const u8, len: usize) -> u64;
}

// Miri cannot call the C shim, so it hashes with a Rust port that native tests
// check against the shim byte-for-byte.
#[cfg(any(test, miri))]
mod xxph3;

/// Compute the XXPH3 64-bit hash used by RocksDB bloom filters.
///
/// RocksDB uses a forked preview version of XXH3 ("XXPH3") that produces
/// different outputs than the final/stable XXH3 (xxHash >= 0.8.0).
pub(crate) fn bloom_hash(key: &[u8]) -> u64 {
    #[cfg(not(miri))]
    {
        c_bloom_hash(key)
    }
    #[cfg(miri)]
    {
        xxph3::xxph3_64(key)
    }
}

#[cfg(not(miri))]
#[allow(unsafe_code)]
fn c_bloom_hash(key: &[u8]) -> u64 {
    // SAFETY: `key` is a valid slice for `key.len()` bytes; the shim only reads it.
    unsafe { brr_xxph3_64(key.as_ptr(), key.len()) }
}

fn legacy_bloom_hash(key: &[u8]) -> u32 {
    const M: u32 = 0xc6a4a793;
    const R: u32 = 24;

    let mut h = 0xbc9f1d34_u32 ^ ((key.len() as u32).wrapping_mul(M));
    let mut chunks = key.chunks_exact(4);
    for chunk in &mut chunks {
        let w = u32::from_le_bytes(chunk.try_into().unwrap());
        h = h.wrapping_add(w);
        h = h.wrapping_mul(M);
        h ^= h >> 16;
    }

    let rem = chunks.remainder();
    // Sign-extend each byte through `as i8 as i32` to match RocksDB's
    // `static_cast<signed char>` in its MurmurHash implementation.
    match rem.len() {
        3 => {
            h = h.wrapping_add(((rem[2] as i8 as i32) as u32) << 16);
            h = h.wrapping_add(((rem[1] as i8 as i32) as u32) << 8);
            h = h.wrapping_add((rem[0] as i8 as i32) as u32);
            h = h.wrapping_mul(M);
            h ^= h >> R;
        }
        2 => {
            h = h.wrapping_add(((rem[1] as i8 as i32) as u32) << 8);
            h = h.wrapping_add((rem[0] as i8 as i32) as u32);
            h = h.wrapping_mul(M);
            h ^= h >> R;
        }
        1 => {
            h = h.wrapping_add((rem[0] as i8 as i32) as u32);
            h = h.wrapping_mul(M);
            h ^= h >> R;
        }
        _ => {}
    }

    h
}

/// Metadata trailer length (same for both new and legacy formats).
const METADATA_LEN: usize = 5;

/// FastLocalBloom filter block.
#[derive(Clone)]
pub(crate) struct BloomFilter {
    /// Raw filter data.
    data: Bytes,
    num_probes: u8,
    num_lines: u32,
    kind: BloomFilterKind,
}

pub(crate) enum CompatBloomFilter {
    Parsed(BloomFilter),
    AlwaysFalse(String),
    AlwaysTrue(String),
}

#[derive(Clone, Copy)]
enum BloomFilterKind {
    FastLocal,
    Legacy { log2_cache_line_bytes: u8 },
}

/// Map a 32-bit hash into `[0, range)` without modulo bias.
///
/// Equivalent to `(hash as u64 * range as u64) >> 32`.
#[inline]
fn fastrange32(hash: u32, range: u32) -> u32 {
    ((hash as u64).wrapping_mul(range as u64) >> 32) as u32
}

impl BloomFilter {
    /// Parse a bloom filter from a raw block (after decompression/checksum).
    ///
    /// Handles both the new (RocksDB 8.x+) and legacy metadata formats.
    pub fn from_block(data: Bytes) -> Result<Self> {
        if data.len() < METADATA_LEN {
            return Err(Error::Format(
                "bloom filter block too short for metadata".into(),
            ));
        }

        let len_with_meta = data.len();
        let raw_num_probes = data[len_with_meta - METADATA_LEN] as i8;

        if raw_num_probes == -1 {
            // New format (RocksDB 8.x+): marker 0xFF at data[len]
            Self::parse_new_format(data)
        } else if raw_num_probes >= 1 {
            // Legacy format: num_probes directly in first metadata byte
            Self::parse_legacy_format(data, raw_num_probes as u8)
        } else {
            Err(Error::Format(format!(
                "unsupported bloom filter format marker: {raw_num_probes}"
            )))
        }
    }

    /// Parse a bloom filter block with RocksDB-compatible fallback behavior.
    ///
    /// Certain malformed or future-version metadata combinations do not cause
    /// RocksDB to reject the SST. Instead, RocksDB degrades the filter to an
    /// "always maybe present" implementation. We mirror that behavior here so
    /// filter metadata issues do not block opening an otherwise readable SST.
    ///
    /// Blocks with no filter bits ahead of the metadata are handled as RocksDB
    /// handles a full filter: an empty block is ignored, and a block of up to
    /// `METADATA_LEN` bytes is a filter with no keys added. For a filter
    /// partition, `SstReader` turns that always-false result into always-true.
    pub fn from_block_rocksdb_compatible(data: Bytes) -> Result<CompatBloomFilter> {
        if data.is_empty() {
            return Ok(CompatBloomFilter::AlwaysTrue(
                "empty bloom filter block".into(),
            ));
        }
        if data.len() <= METADATA_LEN {
            return Ok(CompatBloomFilter::AlwaysFalse(
                "bloom filter block has no filter bits".into(),
            ));
        }

        let len_with_meta = data.len();
        let raw_num_probes = data[len_with_meta - METADATA_LEN] as i8;

        if raw_num_probes == -1 {
            Self::parse_new_format_rocksdb_compatible(data)
        } else if raw_num_probes == -2 {
            Err(Error::Format("Ribbon filters not supported".into()))
        } else if raw_num_probes >= 1 {
            Self::parse_legacy_format_rocksdb_compatible(data, raw_num_probes as u8)
        } else {
            Ok(CompatBloomFilter::AlwaysTrue(format!(
                "future-safe bloom format marker: {raw_num_probes}"
            )))
        }
    }

    /// Parse new bloom filter format (RocksDB 8.x+).
    ///
    /// Metadata: `[0xFF][sub_impl][block_and_probes][reserved: 2B]`
    fn parse_new_format(mut data: Bytes) -> Result<Self> {
        let len_with_meta = data.len();
        let sub_impl = data[len_with_meta - 4];
        if sub_impl != 0 {
            return Err(Error::Format(format!(
                "unsupported bloom sub-implementation: {sub_impl}"
            )));
        }

        let block_and_probes = data[len_with_meta - 3];
        let log2_block_bytes = ((block_and_probes >> 5) & 7) + 6;
        if log2_block_bytes != 6 {
            return Err(Error::Format(format!(
                "unsupported bloom block size: 2^{log2_block_bytes} bytes"
            )));
        }

        let num_probes = block_and_probes & 31;
        if !(1..=30).contains(&num_probes) {
            return Err(Error::Format(format!(
                "invalid bloom num_probes: {num_probes}"
            )));
        }

        let reserved =
            u16::from_le_bytes(data[len_with_meta - 2..len_with_meta].try_into().unwrap());
        if reserved != 0 {
            return Err(Error::Format(
                "unsupported bloom reserved bytes (non-zero)".into(),
            ));
        }

        let len = len_with_meta - METADATA_LEN;
        if len == 0 || !len.is_multiple_of(64) {
            return Err(Error::Format(format!(
                "bloom filter data not aligned to 64-byte cache lines: {len} bytes"
            )));
        }
        let num_lines = (len / 64) as u32;

        data.truncate(len);
        Ok(Self {
            data,
            num_probes,
            num_lines,
            kind: BloomFilterKind::FastLocal,
        })
    }

    fn parse_new_format_rocksdb_compatible(data: Bytes) -> Result<CompatBloomFilter> {
        let len_with_meta = data.len();
        let sub_impl = data[len_with_meta - 4];
        let block_and_probes = data[len_with_meta - 3];
        let log2_block_bytes = ((block_and_probes >> 5) & 7) + 6;
        let num_probes = block_and_probes & 31;
        let reserved =
            u16::from_le_bytes(data[len_with_meta - 2..len_with_meta].try_into().unwrap());

        if !(1..=30).contains(&num_probes) {
            return Ok(CompatBloomFilter::AlwaysTrue(format!(
                "future-safe bloom num_probes: {num_probes}"
            )));
        }
        if reserved != 0 {
            return Ok(CompatBloomFilter::AlwaysTrue(
                "future-safe non-zero bloom reserved bytes".into(),
            ));
        }
        if sub_impl != 0 || log2_block_bytes != 6 {
            return Ok(CompatBloomFilter::AlwaysTrue(format!(
                "future-safe bloom sub_impl/block size: sub_impl={sub_impl}, log2_block_bytes={log2_block_bytes}"
            )));
        }

        Ok(CompatBloomFilter::Parsed(Self::parse_new_format(data)?))
    }

    /// Parse legacy bloom filter format.
    ///
    /// Metadata: `[num_probes: u8][num_lines: u32 LE]`
    fn parse_legacy_format(mut data: Bytes, num_probes: u8) -> Result<Self> {
        let len_with_meta = data.len();
        let num_lines =
            u32::from_le_bytes(data[len_with_meta - 4..len_with_meta].try_into().unwrap());

        let len = len_with_meta - METADATA_LEN;
        if num_lines == 0 || !len.is_multiple_of(num_lines as usize) {
            return Err(Error::Format(format!(
                "bloom filter data length mismatch: got {len} bytes, num_lines={num_lines}"
            )));
        }
        let line_bytes = len / num_lines as usize;
        if !line_bytes.is_power_of_two() {
            return Err(Error::Format(format!(
                "legacy bloom cache line size is not a power of two: {line_bytes}"
            )));
        }
        let log2_cache_line_bytes = line_bytes.ilog2() as u8;

        data.truncate(len);
        Ok(Self {
            data,
            num_probes,
            num_lines,
            kind: BloomFilterKind::Legacy {
                log2_cache_line_bytes,
            },
        })
    }

    fn parse_legacy_format_rocksdb_compatible(
        data: Bytes,
        num_probes: u8,
    ) -> Result<CompatBloomFilter> {
        let len_with_meta = data.len();
        let num_lines =
            u32::from_le_bytes(data[len_with_meta - 4..len_with_meta].try_into().unwrap());
        let len = len_with_meta - METADATA_LEN;

        if num_lines == 0 || !len.is_multiple_of(num_lines as usize) {
            return Ok(CompatBloomFilter::AlwaysTrue(format!(
                "future-safe legacy bloom geometry: len={len}, num_lines={num_lines}, num_probes={num_probes}"
            )));
        }
        let line_bytes = len / num_lines as usize;
        if !line_bytes.is_power_of_two() {
            return Ok(CompatBloomFilter::AlwaysTrue(format!(
                "future-safe legacy bloom cache line size: {line_bytes}"
            )));
        }

        Ok(CompatBloomFilter::Parsed(Self::parse_legacy_format(
            data, num_probes,
        )?))
    }

    /// Test whether `user_key` may be present.
    ///
    /// Returns `false` only if the key is definitely not in the set.
    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        if self.num_lines == 0 {
            return true;
        }

        match self.kind {
            BloomFilterKind::FastLocal => {
                let hash = bloom_hash(user_key);
                let h1 = hash as u32;
                let mut h2 = (hash >> 32) as u32;

                let line_idx = fastrange32(h1, self.num_lines) as usize;
                let line_start = line_idx * 64;
                let line = &self.data[line_start..line_start + 64];

                for _ in 0..self.num_probes {
                    let bit_pos = (h2 >> 23) as usize;
                    let byte_idx = bit_pos / 8;
                    let bit_mask = 1u8 << (bit_pos % 8);

                    if line[byte_idx] & bit_mask == 0 {
                        return false;
                    }

                    h2 = h2.wrapping_mul(0x9e3779b9);
                }

                true
            }
            BloomFilterKind::Legacy {
                log2_cache_line_bytes,
            } => {
                let mut h = legacy_bloom_hash(user_key);
                let delta = h.rotate_right(17);
                let line_bytes = 1usize << log2_cache_line_bytes;
                let line_idx = (h % self.num_lines) as usize;
                let line_start = line_idx * line_bytes;
                let line = &self.data[line_start..line_start + line_bytes];
                let log2_cache_line_bits = log2_cache_line_bytes as u32 + 3;

                for _ in 0..self.num_probes {
                    let bit_pos = h & ((1u32 << log2_cache_line_bits) - 1);
                    let byte_idx = (bit_pos / 8) as usize;
                    let bit_mask = 1u8 << (bit_pos % 8);
                    if line[byte_idx] & bit_mask == 0 {
                        return false;
                    }
                    h = h.wrapping_add(delta);
                }

                true
            }
        }
    }
}

/// Bloom filter loaded from an SST file -- either a single full filter
/// or a partitioned filter with per-partition bloom blocks.
#[derive(Clone)]
pub struct SstBloomFilter(SstBloomFilterInner);

#[derive(Clone)]
enum SstBloomFilterInner {
    Full(BloomFilter),
    AlwaysFalse,
    AlwaysTrue,
    Partitioned(PartitionedBloomFilter),
}

#[derive(Clone)]
pub(crate) enum PartitionBloomFilter {
    Parsed(BloomFilter),
    #[cfg_attr(not(test), allow(dead_code))]
    AlwaysFalse,
    AlwaysTrue,
}

/// Separator search metadata is kept apart from the larger filter records.
/// Most probes touch only the dense u64 array, following separator pointers
/// only when the first eight distinguishing bytes tie.
#[derive(Clone)]
struct PartitionedBloomFilter {
    partitions: Vec<(Vec<u8>, PartitionBloomFilter)>,
    key_prefixes: Vec<u64>,
    common_prefix: Vec<u8>,
}

/// Big-endian order matches bytewise order whenever the padded prefixes
/// differ. Equal prefixes always fall back to the original full-key order,
/// including short keys and keys containing zero bytes.
#[inline]
fn partition_key_prefix(key: &[u8]) -> u64 {
    let mut prefix = [0; 8];
    let len = key.len().min(prefix.len());
    prefix[..len].copy_from_slice(&key[..len]);
    u64::from_be_bytes(prefix)
}

impl PartitionedBloomFilter {
    fn new(partitions: Vec<(Vec<u8>, PartitionBloomFilter)>) -> Self {
        let common_prefix = match partitions.first() {
            None => Vec::new(),
            Some((first, _)) => {
                // Inspect every separator so even malformed, unsorted input
                // cannot make stripping the prefix index past a short key.
                let len = partitions
                    .iter()
                    .skip(1)
                    .fold(first.len(), |len, (key, _)| {
                        first[..len]
                            .iter()
                            .zip(key)
                            .take_while(|(a, b)| a == b)
                            .count()
                    });
                first[..len].to_vec()
            }
        };
        let key_prefixes = partitions
            .iter()
            .map(|(key, _)| partition_key_prefix(&key[common_prefix.len()..]))
            .collect();
        Self {
            partitions,
            key_prefixes,
            common_prefix,
        }
    }

    /// First separator >= key, clamped to the last partition as in RocksDB.
    /// An empty filter index is permissive and has no partition to select.
    fn partition_index(&self, key: &[u8]) -> Option<usize> {
        let n = self.partitions.len();
        if n <= 1 {
            return (n == 1).then_some(0);
        }

        // Classify keys outside the common prefix before stripping it.
        let lcp = self.common_prefix.len();
        if lcp > 0 {
            let head = &key[..key.len().min(lcp)];
            match head.cmp(&self.common_prefix[..head.len()]) {
                std::cmp::Ordering::Less => return Some(0),
                std::cmp::Ordering::Greater => return Some(n - 1),
                std::cmp::Ordering::Equal if key.len() < lcp => return Some(0),
                std::cmp::Ordering::Equal => {}
            }
        }
        let prefix = partition_key_prefix(&key[lcp..]);
        let mut lo = 0;
        let mut hi = n;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let less = match self.key_prefixes[mid].cmp(&prefix) {
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Equal => self.partitions[mid].0.as_slice() < key,
            };
            if less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Some(lo.min(n - 1))
    }
}

impl SstBloomFilter {
    pub(crate) fn full(filter: BloomFilter) -> Self {
        Self(SstBloomFilterInner::Full(filter))
    }

    /// Build a partitioned filter from `(separator, filter)` pairs.
    ///
    /// Separators must be bare user keys: [`Self::may_contain`] compares them
    /// bytewise against lookup user keys. `SstReader::open` guarantees this by
    /// rejecting files whose index keys are internal keys
    /// (`rocksdb.index.key.is.user.key` 0 or absent), whose separators would
    /// carry an 8-byte trailer and mis-route lookups.
    pub(crate) fn partitioned(partitions: Vec<(Vec<u8>, PartitionBloomFilter)>) -> Self {
        Self(SstBloomFilterInner::Partitioned(
            PartitionedBloomFilter::new(partitions),
        ))
    }

    pub(crate) fn always_true() -> Self {
        Self(SstBloomFilterInner::AlwaysTrue)
    }

    pub(crate) fn always_false() -> Self {
        Self(SstBloomFilterInner::AlwaysFalse)
    }

    /// Parse a full bloom filter from a raw filter-block body (strict).
    ///
    /// `data` is the decompressed, checksum-stripped filter block — exactly the
    /// bytes the read path hands to the parser once it has walked the
    /// footer → metaindex → filter-handle chain. The strict parser rejects any
    /// unrecognized or malformed metadata rather than degrading.
    ///
    /// Exposed so the untrusted integer-arithmetic-on-length parsing (probe
    /// count, cache-line geometry, `num_lines`) can be fuzzed directly instead
    /// of only through the full `SstReader::open` funnel, where a coherent
    /// metaindex chain must survive mutation for the parser to ever run.
    pub fn from_block(data: Bytes) -> Result<Self> {
        BloomFilter::from_block(data).map(Self::full)
    }

    /// Parse a full bloom filter with RocksDB-compatible degradation.
    ///
    /// This is the parser the production read path uses: malformed or
    /// future-version metadata degrades to an always-true / always-false filter
    /// (mirroring RocksDB) instead of failing the open. Like [`Self::from_block`]
    /// it operates on the raw filter-block body and is exposed for direct
    /// fuzzing of the same untrusted length arithmetic.
    pub fn from_block_rocksdb_compatible(data: Bytes) -> Result<Self> {
        Ok(match BloomFilter::from_block_rocksdb_compatible(data)? {
            CompatBloomFilter::Parsed(filter) => Self::full(filter),
            CompatBloomFilter::AlwaysTrue(_) => Self::always_true(),
            CompatBloomFilter::AlwaysFalse(_) => Self::always_false(),
        })
    }

    /// Returns the approximate heap memory used by this bloom filter in bytes.
    pub fn heap_size(&self) -> usize {
        match &self.0 {
            SstBloomFilterInner::Full(f) => f.data.len(),
            SstBloomFilterInner::AlwaysFalse => 0,
            SstBloomFilterInner::AlwaysTrue => 0,
            SstBloomFilterInner::Partitioned(filter) => {
                filter.key_prefixes.capacity() * std::mem::size_of::<u64>()
                    + filter.common_prefix.capacity()
                    + filter
                        .partitions
                        .iter()
                        .map(|(sep, f)| {
                            sep.len()
                                + match f {
                                    PartitionBloomFilter::Parsed(filter) => filter.data.len(),
                                    PartitionBloomFilter::AlwaysFalse
                                    | PartitionBloomFilter::AlwaysTrue => 0,
                                }
                        })
                        .sum::<usize>()
            }
        }
    }

    /// Test whether `user_key` may be present in the SST.
    pub fn may_contain(&self, user_key: &[u8]) -> bool {
        match &self.0 {
            SstBloomFilterInner::Full(filter) => filter.may_contain(user_key),
            SstBloomFilterInner::AlwaysFalse => false,
            SstBloomFilterInner::AlwaysTrue => true,
            SstBloomFilterInner::Partitioned(filter) => {
                let Some(idx) = filter.partition_index(user_key) else {
                    return true;
                };
                match &filter.partitions[idx].1 {
                    PartitionBloomFilter::Parsed(filter) => filter.may_contain(user_key),
                    PartitionBloomFilter::AlwaysFalse => false,
                    PartitionBloomFilter::AlwaysTrue => true,
                }
            }
        }
    }
}

// Bloom parsing and both probe formats run under Miri: the new-format probe
// hashes with the Rust XXPH3 port there instead of the C shim.
#[cfg(test)]
mod tests;
