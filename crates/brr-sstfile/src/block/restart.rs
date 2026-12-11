use crate::error::{Error, Result};

use super::{walk, Block};

impl Block {
    /// Get the full key at a restart point (shared_len must be 0).
    ///
    /// Returns a slice into the block data — no allocation needed since
    /// restart points always store the complete key (shared_len == 0).
    /// Delegates to [`walk::key_at_restart`].
    pub(crate) fn key_at_restart(&self, restart_idx: usize) -> Result<&[u8]> {
        walk::key_at_restart(&self.data, &self.meta, restart_idx)
    }

    /// Get the first key in this block.
    ///
    /// This is the key at restart point 0 (always complete, shared_len == 0).
    pub fn first_key(&self) -> Result<&[u8]> {
        self.key_at_restart(0)
    }

    /// Get the last key in this block.
    ///
    /// Starts from the last restart point and iterates forward to the final entry.
    pub fn last_key(&self) -> Result<Vec<u8>> {
        let last_restart = self.meta.num_restarts - 1;
        let mut offset = self.meta.restart_offset(&self.data, last_restart)?;
        let mut key = Vec::new();
        let entries_len = self.entries_data().len();

        while offset < entries_len {
            let (shared_len, key_delta, _, next_offset) = self.decode_entry(offset)?;
            Self::extend_reconstructed_key(&mut key, shared_len, key_delta)?;
            offset = next_offset;
        }

        if key.is_empty() {
            return Err(Error::Format("block has no entries".into()));
        }
        Ok(key)
    }

    /// Binary search restart points to find where scanning for `target` should
    /// begin. Delegates to [`walk::search_restart_point_with`].
    pub(crate) fn search_restart_point_with<F>(
        &self,
        target: &[u8],
        key_transform: F,
    ) -> Result<usize>
    where
        F: Fn(&[u8]) -> &[u8],
    {
        walk::search_restart_point_with(&self.data, &self.meta, target, key_transform)
    }
}
