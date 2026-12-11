use crate::error::{Error, Result};
use crate::format::{BlockHandle, BLOCK_TRAILER_LEN};

use super::{walk, Block};

impl Block {
    /// Append `key_delta` onto `key` after truncating to `shared_len`.
    /// Delegates to [`walk::extend_reconstructed_key`].
    #[inline]
    pub(crate) fn extend_reconstructed_key(
        key: &mut Vec<u8>,
        shared_len: usize,
        key_delta: &[u8],
    ) -> Result<()> {
        walk::extend_reconstructed_key(key, shared_len, key_delta)
    }

    pub(crate) fn reconstruct_delta_encoded_handle(
        prev: BlockHandle,
        delta_size: i64,
    ) -> Result<BlockHandle> {
        let offset = prev
            .offset
            .checked_add(prev.size)
            .and_then(|o| o.checked_add(BLOCK_TRAILER_LEN as u64))
            .ok_or_else(|| Error::Format("block handle offset overflow".into()))?;
        let size = if delta_size >= 0 {
            prev.size
                .checked_add(delta_size as u64)
                .ok_or_else(|| Error::Format("block handle size overflow".into()))?
        } else {
            prev.size
                .checked_sub(delta_size.unsigned_abs())
                .ok_or_else(|| Error::Format("block handle size underflow".into()))?
        };
        Ok(BlockHandle { offset, size })
    }
}
