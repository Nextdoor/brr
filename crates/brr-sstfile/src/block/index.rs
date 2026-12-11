use crate::coding::{decode_block_handle, decode_varsignedint64};
use crate::error::{Error, Result};
use crate::format::BlockHandle;

use super::Block;

impl Block {
    /// Collect all BlockHandles from an index block.
    ///
    /// Used during `SstReader::open()` to enumerate partition handles so that
    /// all partition index blocks can be pinned in memory.
    pub fn all_block_handles(&self) -> Result<Vec<BlockHandle>> {
        let mut handles = Vec::new();
        let mut offset = 0;
        let mut key = Vec::new();
        let entries_len = self.entries_data().len();
        let mut prev_handle: Option<BlockHandle> = None;

        while offset < entries_len {
            let (shared_len, key_delta, value, next_offset) = self.decode_entry(offset)?;
            Self::extend_reconstructed_key(&mut key, shared_len, key_delta)?;

            let handle = if self.meta.value_delta_encoded && shared_len != 0 {
                let (delta_size, _) = decode_varsignedint64(value)?;
                let prev = prev_handle
                    .ok_or_else(|| Error::Format("delta value without base handle".into()))?;
                Self::reconstruct_delta_encoded_handle(prev, delta_size)?
            } else {
                let (h, _) = decode_block_handle(value)?;
                h
            };

            handles.push(handle);
            prev_handle = Some(handle);
            offset = next_offset;
        }

        Ok(handles)
    }

    /// Collect all `(key, BlockHandle)` pairs from an index block.
    ///
    /// Like `all_block_handles()` but also returns the fully-reconstructed key
    /// for each entry (prefix decompression resolved). Used to build the flat
    /// index at `KeyRangeIndex` construction time.
    pub fn all_keyed_block_handles(&self) -> Result<Vec<(Vec<u8>, BlockHandle)>> {
        let mut entries = Vec::new();
        let mut offset = 0;
        let mut key = Vec::new();
        let entries_len = self.entries_data().len();
        let mut prev_handle: Option<BlockHandle> = None;

        while offset < entries_len {
            let (shared_len, key_delta, value, next_offset) = self.decode_entry(offset)?;
            Self::extend_reconstructed_key(&mut key, shared_len, key_delta)?;

            let handle = if self.meta.value_delta_encoded && shared_len != 0 {
                let (delta_size, _) = decode_varsignedint64(value)?;
                let prev = prev_handle
                    .ok_or_else(|| Error::Format("delta value without base handle".into()))?;
                Self::reconstruct_delta_encoded_handle(prev, delta_size)?
            } else {
                let (h, _) = decode_block_handle(value)?;
                h
            };

            entries.push((key.clone(), handle));
            prev_handle = Some(handle);
            offset = next_offset;
        }

        Ok(entries)
    }

    /// Index block lookup: find the `BlockHandle` for the key using raw comparison.
    ///
    /// Used for metaindex blocks where keys are plain strings like `"rocksdb.index"`.
    pub fn seek_block_handle_raw(&self, key: &[u8]) -> Result<Option<BlockHandle>> {
        self.seek_block_handle_with(key, |k| k)
    }

    fn seek_block_handle_with<F>(
        &self,
        user_key: &[u8],
        key_transform: F,
    ) -> Result<Option<BlockHandle>>
    where
        F: Fn(&[u8]) -> &[u8],
    {
        let restart_idx = self.search_restart_point_with(user_key, &key_transform)?;
        let mut offset = self.meta.restart_offset(&self.data, restart_idx)?;
        let mut key = Vec::new();
        let entries_len = self.entries_data().len();
        let mut prev_handle: Option<BlockHandle> = None;

        while offset < entries_len {
            let (shared_len, key_delta, value, next_offset) = self.decode_entry(offset)?;
            Self::extend_reconstructed_key(&mut key, shared_len, key_delta)?;

            let handle = if self.meta.value_delta_encoded && shared_len != 0 {
                let (delta_size, _) = decode_varsignedint64(value)?;
                let prev = prev_handle
                    .ok_or_else(|| Error::Format("delta value without base handle".into()))?;
                Self::reconstruct_delta_encoded_handle(prev, delta_size)?
            } else {
                let (h, _) = decode_block_handle(value)?;
                h
            };

            let comparable = key_transform(&key);
            match comparable.cmp(user_key) {
                std::cmp::Ordering::Equal => return Ok(Some(handle)),
                std::cmp::Ordering::Greater => return Ok(None),
                std::cmp::Ordering::Less => {}
            }

            prev_handle = Some(handle);
            offset = next_offset;
        }

        Ok(None)
    }
}
