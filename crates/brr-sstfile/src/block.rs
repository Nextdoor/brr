//! SST block parsing and key lookup.
//!
//! Layout: `[entries...][restart_offsets (4B each)][num_restarts (4B)]`
//!
//! Two entry formats depending on `value_delta_encoded`:
//! - Standard (data/metaindex): `[shared varint][non_shared varint][value_len varint][key_delta][value]`
//! - Delta (index blocks, format_version >= 4): `[shared varint][non_shared varint][key_delta][value varints]`

use bytes::Bytes;

use crate::error::{Error, Result};
use crate::internal_key::INTERNAL_KEY_TRAILER_LEN;

mod data;
mod index;
mod parse;
mod restart;
mod value;
pub(crate) mod walk;

#[cfg(test)]
mod tests;

/// Per-entry size limits enforced when reading user keys and values out
/// of data blocks.
///
/// Both bounds are inclusive: an entry is rejected only when its
/// decoded size is **strictly greater** than the corresponding limit.
/// The checks apply to data blocks only — index, metaindex, properties,
/// and filter blocks are never bound by these limits.
///
/// `max_user_key_size` is enforced against the **user key length**
/// (i.e. the internal key length minus the 8-byte sequence/type
/// trailer). `max_value_size` is enforced against the decoded value
/// length before any allocation.
#[derive(Debug, Clone, Copy)]
pub struct EntrySizeLimits {
    pub max_user_key_size: usize,
    pub max_value_size: usize,
}

impl EntrySizeLimits {
    /// Default cap of 1 MiB for both keys and values, matching the
    /// documented storage spec.
    pub const DEFAULT_USER_KEY_SIZE: usize = 1 << 20;
    pub const DEFAULT_VALUE_SIZE: usize = 1 << 20;

    /// Construct a limits pair without validation.
    pub const fn new(max_user_key_size: usize, max_value_size: usize) -> Self {
        Self {
            max_user_key_size,
            max_value_size,
        }
    }

    /// Sentinel that disables enforcement. Use only for tests and
    /// internal scans that intentionally bypass the spec.
    pub const fn unlimited() -> Self {
        Self {
            max_user_key_size: usize::MAX,
            max_value_size: usize::MAX,
        }
    }

    /// Check that the reconstructed internal key (`shared_len + non_shared_len`)
    /// is permitted under the user-key cap.
    ///
    /// Returns `KeyTooLarge` with the *user* key size (internal length minus
    /// the 8-byte sequence/type trailer) when the limit is exceeded. Returns
    /// `Format` if the two operands overflow `usize`, which indicates corrupt
    /// varint lengths — the surrounding decode path uses the same pattern for
    /// other overflow guards.
    #[inline]
    pub(crate) fn check_internal_key_len(
        &self,
        shared_len: usize,
        non_shared_len: usize,
    ) -> Result<()> {
        let internal_key_len = shared_len
            .checked_add(non_shared_len)
            .ok_or_else(|| Error::Format("entry key length overflow".into()))?;
        // Saturating subtraction: a malformed entry without a trailer
        // is reported at its raw decoded size rather than overflowing.
        let user_key_len = internal_key_len.saturating_sub(INTERNAL_KEY_TRAILER_LEN);
        if user_key_len > self.max_user_key_size {
            return Err(Error::KeyTooLarge {
                size: user_key_len,
                limit: self.max_user_key_size,
            });
        }
        Ok(())
    }

    /// Check that a decoded value length is permitted.
    #[inline]
    pub(crate) fn check_value_len(&self, value_len: usize) -> Result<()> {
        if value_len > self.max_value_size {
            return Err(Error::ValueTooLarge {
                size: value_len,
                limit: self.max_value_size,
            });
        }
        Ok(())
    }
}

impl Default for EntrySizeLimits {
    fn default() -> Self {
        Self {
            max_user_key_size: Self::DEFAULT_USER_KEY_SIZE,
            max_value_size: Self::DEFAULT_VALUE_SIZE,
        }
    }
}

/// Outcome of a point lookup within a single data block.
pub enum GetResult {
    /// Key found with an owned value, copied out of the decompressed block
    /// buffer. Does not alias block storage, so it outlives the scratch the
    /// block was decoded from.
    Found(Bytes),
    /// Key found as a deletion tombstone.
    Tombstone,
    /// Key not present in this block.
    NotFound,
}

/// Hash bucket value: slot is empty — key not in this block.
const HASH_NO_ENTRY: u8 = 0xFF;
/// Hash bucket value: multiple keys hashed to this slot — fall back to binary search.
const HASH_COLLISION: u8 = 0xFE;

/// RocksDB MurmurHash1 (`rocksdb/util/hash.cc`) with seed 397.
///
/// This is `GetSliceHash(key)` — the hash function used by the data block
/// hash index. Must produce identical values to the C++ implementation.
#[inline]
fn rocksdb_hash(data: &[u8]) -> u32 {
    const M: u32 = 0xc6a4_a793;
    const R: u32 = 24;
    const SEED: u32 = 397;

    let n = data.len() as u32;
    let mut h: u32 = SEED ^ n.wrapping_mul(M);

    // Process 4 bytes at a time.
    let mut i = 0;
    while i + 4 <= data.len() {
        let w = u32::from_le_bytes([data[i], data[i + 1], data[i + 2], data[i + 3]]);
        h = h.wrapping_add(w);
        h = h.wrapping_mul(M);
        h ^= h >> 16;
        i += 4;
    }

    // Remaining bytes with sign-extension matching C++ `static_cast<int8_t>`.
    match data.len() - i {
        3 => {
            h = h.wrapping_add((data[i + 2] as i8 as u32) << 16);
            h = h.wrapping_add((data[i + 1] as i8 as u32) << 8);
            h = h.wrapping_add(data[i] as i8 as u32);
            h = h.wrapping_mul(M);
            h ^= h >> R;
        }
        2 => {
            h = h.wrapping_add((data[i + 1] as i8 as u32) << 8);
            h = h.wrapping_add(data[i] as i8 as u32);
            h = h.wrapping_mul(M);
            h ^= h >> R;
        }
        1 => {
            h = h.wrapping_add(data[i] as i8 as u32);
            h = h.wrapping_mul(M);
            h ^= h >> R;
        }
        _ => {}
    }

    h
}

/// Parsed metadata extracted from an SST block's trailer.
///
/// Plain old data — cacheable alongside compressed block data so that
/// repeated reads avoid re-validating the trailer and hash index. The
/// restart offsets themselves are not materialized; they are read out of
/// the block bytes on demand via [`Self::restart_offset`].
#[derive(Clone)]
pub struct BlockMeta {
    pub(crate) num_restarts: usize,
    pub(crate) value_delta_encoded: bool,
    pub(crate) entries_end: usize,
    pub(crate) hash_num_buckets: u16,
    pub(crate) hash_buckets_offset: u32,
    pub(crate) index_values_include_first_key: bool,
}

impl BlockMeta {
    /// Restart offset `idx`, read straight from the block bytes: the restart
    /// array sits at `entries_end` as fixed-width LE u32s, so nothing is
    /// materialized at parse time. `data` must be the decompressed image the
    /// meta was parsed from (the parse validated the array bounds); the
    /// bounds check here only guards against a mismatched `data`.
    pub(crate) fn restart_offset(&self, data: &[u8], idx: usize) -> Result<usize> {
        let off = self.entries_end + idx * 4;
        let bytes = data
            .get(off..off + 4)
            .ok_or_else(|| Error::Format("restart array out of bounds".into()))?;
        Ok(u32::from_le_bytes(bytes.try_into().unwrap()) as usize)
    }
}

/// A parsed SST block.
pub struct Block {
    pub(crate) data: Bytes,
    pub(crate) meta: BlockMeta,
}

impl Block {
    /// Return a reference to the parsed metadata for caching.
    pub fn meta(&self) -> &BlockMeta {
        &self.meta
    }
}
