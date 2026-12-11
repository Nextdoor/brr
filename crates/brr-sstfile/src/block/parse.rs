use bytes::Bytes;

use crate::error::{Error, Result};
use crate::format::{
    DATA_BLOCK_HASH_INDEX_BIT, DATA_BLOCK_UNSUPPORTED_FEATURE_BITS,
    MAX_BLOCK_SIZE_SUPPORTED_BY_HASH_INDEX, NUM_RESTARTS_MASK,
};

use super::{walk, Block, BlockMeta};

impl BlockMeta {
    /// Parse the restart array and optional data-block hash index from a
    /// block's trailer, operating on a borrowed slice so callers that
    /// decompress into a reusable buffer can parse without owning the block
    /// (the borrowed point-lookup hot path). [`Block::new`] wraps this together
    /// with the owned data buffer.
    pub fn parse(
        data: &[u8],
        value_delta_encoded: bool,
        index_values_include_first_key: bool,
    ) -> Result<Self> {
        if data.len() < 4 {
            return Err(Error::Format("block too short for restart count".into()));
        }

        let raw_footer = u32::from_le_bytes(data[data.len() - 4..].try_into().unwrap());
        if raw_footer & DATA_BLOCK_UNSUPPORTED_FEATURE_BITS != 0 {
            return Err(Error::Format(
                "unrecognized feature in block footer (reserved bits set)".into(),
            ));
        }

        let has_hash_index = (raw_footer & DATA_BLOCK_HASH_INDEX_BIT) != 0
            && data.len() <= MAX_BLOCK_SIZE_SUPPORTED_BY_HASH_INDEX;
        let num_restarts = (raw_footer & NUM_RESTARTS_MASK) as usize;

        let hash_trailer_size = if has_hash_index {
            if data.len() < 6 {
                return Err(Error::Format(
                    "block too short for hash index trailer".into(),
                ));
            }
            let num_buckets =
                u16::from_le_bytes(data[data.len() - 6..data.len() - 4].try_into().unwrap())
                    as usize;
            num_buckets + 2
        } else {
            0
        };

        let suffix_size = num_restarts * 4 + hash_trailer_size + 4;
        if data.len() < suffix_size {
            return Err(Error::Format(format!(
                "block too short for {num_restarts} restart points"
            )));
        }
        if num_restarts == 0 {
            return Err(Error::Format("block has zero restart points".into()));
        }

        let entries_end = data.len() - suffix_size;

        let (hash_num_buckets, hash_buckets_offset) = if has_hash_index {
            let num_buckets =
                u16::from_le_bytes(data[data.len() - 6..data.len() - 4].try_into().unwrap());
            let buckets_offset = entries_end + num_restarts * 4;
            (num_buckets, buckets_offset as u32)
        } else {
            (0, 0)
        };

        Ok(Self {
            num_restarts,
            value_delta_encoded,
            entries_end,
            hash_num_buckets,
            hash_buckets_offset,
            index_values_include_first_key,
        })
    }
}

impl Block {
    /// Parse a data or metaindex block (3-varint entry headers).
    pub fn new(data: Bytes) -> Result<Self> {
        Self::parse(data, false, false)
    }

    /// Parse an index block (top-level, partition, or filter-partition).
    ///
    /// `value_delta_encoded` follows the file's
    /// `rocksdb.index.value.is.delta.encoded` property: RocksDB writes
    /// delta-encoded index values (2-varint entry headers) for
    /// format_version >= 4, EXCEPT when `block_align` is set — padding gaps
    /// between data blocks make handle deltas unrepresentable, so aligned
    /// tables fall back to the standard 3-varint format.
    pub fn new_index(data: Bytes, value_delta_encoded: bool) -> Result<Self> {
        Self::parse(data, value_delta_encoded, false)
    }

    /// Parse an index block whose values include a length-prefixed
    /// `first_internal_key` after the handle payload.
    pub fn new_index_with_first_key(data: Bytes, value_delta_encoded: bool) -> Result<Self> {
        Self::parse(data, value_delta_encoded, true)
    }

    fn parse(
        data: Bytes,
        value_delta_encoded: bool,
        index_values_include_first_key: bool,
    ) -> Result<Self> {
        let meta = BlockMeta::parse(&data, value_delta_encoded, index_values_include_first_key)?;
        Ok(Self { data, meta })
    }

    /// Approximate total heap memory used by this block: the raw data buffer
    /// (the parsed meta is plain old data). Used by the block cache weigher.
    pub fn heap_size(&self) -> usize {
        self.data.len()
    }

    /// The data region (excluding restart array, hash index, and footer).
    pub(crate) fn entries_data(&self) -> &[u8] {
        &self.data[..self.meta.entries_end]
    }

    /// Decode one entry at `offset`. Delegates to [`walk::decode_entry`].
    pub(crate) fn decode_entry(&self, offset: usize) -> Result<(usize, &[u8], &[u8], usize)> {
        walk::decode_entry(self.entries_data(), offset, &self.meta)
    }
}
