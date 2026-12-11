use crate::error::Result;

use super::walk::{get_in_block, scan_in_block};
use super::{Block, EntrySizeLimits, GetResult};

impl Block {
    /// Point lookup returning a [`GetResult`] that distinguishes tombstones from
    /// misses. Delegates to [`get_in_block`].
    pub fn get_with_context(&self, user_key: &[u8], limits: &EntrySizeLimits) -> Result<GetResult> {
        get_in_block(&self.data, &self.meta, user_key, limits)
    }

    /// Scan the half-open range `[start_key, end_key)`. Delegates to
    /// [`scan_in_block`].
    pub fn scan_entries(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limits: &EntrySizeLimits,
    ) -> Result<Vec<(Vec<u8>, GetResult)>> {
        scan_in_block(&self.data, &self.meta, start_key, Some(end_key), limits)
    }

    /// Raw key lookup: find the value for `key` using byte-for-byte comparison.
    ///
    /// Unlike `get()`, this does NOT strip the internal key trailer, making it
    /// suitable for properties blocks where keys are plain strings.
    pub fn get_raw(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let restart_idx = self.search_restart_point_with(key, |k| k)?;
        let mut offset = self.meta.restart_offset(&self.data, restart_idx)?;
        let mut current_key = Vec::new();
        let entries_len = self.entries_data().len();

        while offset < entries_len {
            let (shared_len, key_delta, value, next_offset) = self.decode_entry(offset)?;
            Self::extend_reconstructed_key(&mut current_key, shared_len, key_delta)?;

            match current_key.as_slice().cmp(key) {
                std::cmp::Ordering::Equal => return Ok(Some(value.to_vec())),
                std::cmp::Ordering::Greater => return Ok(None),
                std::cmp::Ordering::Less => {}
            }

            offset = next_offset;
        }

        Ok(None)
    }
}
