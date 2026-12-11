//! Block-entry walk, search, and decode over borrowed `&[u8]` + [`super::BlockMeta`].
//!
//! Point lookup, range scan, and full scan all live here; the owned
//! [`super::Block`] methods delegate to them. Found values are copied out
//! (`Bytes::copy_from_slice`, ~200B typical) so the decompressed block buffer
//! can be reused across calls without per-call allocation.

use bytes::Bytes;

use crate::coding::decode_varint64;
use crate::error::{Error, Result};
use crate::internal_key::{extract_user_key, extract_value_type, ValueType};

use super::{rocksdb_hash, BlockMeta, EntrySizeLimits, GetResult, HASH_COLLISION, HASH_NO_ENTRY};

/// Point lookup, copying the found value out.
///
/// `limits` applies to every entry walked, not just the match — one oversize
/// entry on the search path fails the lookup.
pub fn get_in_block(
    data: &[u8],
    meta: &BlockMeta,
    user_key: &[u8],
    limits: &EntrySizeLimits,
) -> Result<GetResult> {
    let restart_idx = if meta.hash_num_buckets > 0 {
        let hash = rocksdb_hash(user_key);
        let bucket_idx = hash % meta.hash_num_buckets as u32;
        let bucket_val = data[meta.hash_buckets_offset as usize + bucket_idx as usize];
        match bucket_val {
            HASH_NO_ENTRY => return Ok(GetResult::NotFound),
            HASH_COLLISION => search_restart_point(data, meta, user_key)?,
            idx => {
                let i = idx as usize;
                if i >= meta.num_restarts {
                    return Err(Error::Format(
                        "hash index points beyond restart array".into(),
                    ));
                }
                i
            }
        }
    } else {
        search_restart_point(data, meta, user_key)?
    };

    let entries = &data[..meta.entries_end];
    let entries_len = entries.len();
    let mut offset = meta.restart_offset(data, restart_idx)?;
    let mut key = Vec::new();

    while offset < entries_len {
        let (shared_len, key_delta, value, next_offset) = decode_entry(entries, offset, meta)?;
        limits.check_internal_key_len(shared_len, key_delta.len())?;
        limits.check_value_len(value.len())?;

        // Restart entries (shared_len == 0) compare straight from the block
        // slice; the reconstructed `key` is only grown once we walk past them.
        if shared_len == 0 {
            match extract_user_key(key_delta).cmp(user_key) {
                std::cmp::Ordering::Equal => return value_to_get_result(key_delta, value),
                std::cmp::Ordering::Greater => return Ok(GetResult::NotFound),
                std::cmp::Ordering::Less => {
                    // Direct hits and early misses never need key scratch.
                    // Keep the original small-key capacity once the walk does.
                    if key.capacity() == 0 {
                        key = Vec::with_capacity(64);
                    }
                    extend_reconstructed_key(&mut key, 0, key_delta)?;
                }
            }
        } else {
            extend_reconstructed_key(&mut key, shared_len, key_delta)?;
            match extract_user_key(&key).cmp(user_key) {
                std::cmp::Ordering::Equal => return value_to_get_result(&key, value),
                std::cmp::Ordering::Greater => return Ok(GetResult::NotFound),
                std::cmp::Ordering::Less => {}
            }
        }
        offset = next_offset;
    }

    Ok(GetResult::NotFound)
}

/// Scan entries from `start_key`, ascending, first (highest-sequence) entry per
/// user key, copying each value out. `end_key = Some(e)` bounds the walk to the
/// half-open range `[start_key, e)`; `None` runs to the end of the block. A full
/// scan is `(b"", None)` — the empty start key binary-searches to restart 0.
/// `limits` applies to every walked entry.
pub fn scan_in_block(
    data: &[u8],
    meta: &BlockMeta,
    start_key: &[u8],
    end_key: Option<&[u8]>,
    limits: &EntrySizeLimits,
) -> Result<Vec<(Vec<u8>, GetResult)>> {
    let restart_idx = search_restart_point(data, meta, start_key)?;
    let entries = &data[..meta.entries_end];
    let entries_len = entries.len();
    let mut offset = meta.restart_offset(data, restart_idx)?;
    let mut key = Vec::new();
    let mut results: Vec<(Vec<u8>, GetResult)> = Vec::new();

    while offset < entries_len {
        let (shared_len, key_delta, value, next_offset) = decode_entry(entries, offset, meta)?;
        limits.check_internal_key_len(shared_len, key_delta.len())?;
        limits.check_value_len(value.len())?;
        extend_reconstructed_key(&mut key, shared_len, key_delta)?;

        let entry_user_key = extract_user_key(&key);
        if end_key.is_some_and(|e| entry_user_key >= e) {
            break;
        }
        if entry_user_key < start_key {
            offset = next_offset;
            continue;
        }
        // Entries are user-key-ascending, seq-descending, so the last pushed
        // result is the previous emitted user key — dedup against it directly.
        if results
            .last()
            .is_some_and(|(k, _)| k.as_slice() == entry_user_key)
        {
            offset = next_offset;
            continue;
        }

        let result = value_to_get_result(&key, value)?;
        results.push((entry_user_key.to_vec(), result));
        offset = next_offset;
    }

    Ok(results)
}

/// Decoded `(internal_key, value)` → [`GetResult`], copying the value out.
fn value_to_get_result(key: &[u8], value: &[u8]) -> Result<GetResult> {
    match extract_value_type(key) {
        Some(ValueType::Value) | None => Ok(GetResult::Found(Bytes::copy_from_slice(value))),
        Some(ValueType::ValuePreferredSeqno) => Ok(GetResult::Found(Bytes::copy_from_slice(
            unpack_value_preferred_seqno(value)?,
        ))),
        Some(ValueType::WideColumnEntity) => Ok(GetResult::Found(Bytes::copy_from_slice(
            unpack_wide_column_default_value(value)?,
        ))),
        Some(
            ValueType::Deletion | ValueType::DeletionWithTimestamp | ValueType::SingleDeletion,
        ) => Ok(GetResult::Tombstone),
        Some(ValueType::Merge) => Err(Error::UnsupportedEntryType(0x2)),
        Some(ValueType::BlobIndex) => Err(Error::UnsupportedEntryType(0x11)),
        Some(ValueType::Unknown(t)) => Err(Error::UnsupportedEntryType(t)),
    }
}

// Low-level helpers shared by the entry-walk functions above.

fn search_restart_point(data: &[u8], meta: &BlockMeta, target: &[u8]) -> Result<usize> {
    search_restart_point_with(data, meta, target, extract_user_key)
}

/// Binary search restart points for where a walk for `target` should begin:
/// the first restart whose comparable key is >= `target`, or the immediately
/// preceding restart when `target` falls between restart keys. Exact matches
/// must start from the first matching restart, not the last — duplicate user
/// keys can span restart points.
///
/// `key_transform` extracts the comparable portion of the stored restart key
/// (`extract_user_key` for data blocks, identity for raw metaindex /
/// properties keys); it monomorphizes away.
pub(super) fn search_restart_point_with(
    data: &[u8],
    meta: &BlockMeta,
    target: &[u8],
    key_transform: impl Fn(&[u8]) -> &[u8],
) -> Result<usize> {
    if meta.num_restarts == 0 {
        return Err(Error::Format("block has no restart points".into()));
    }

    let mut left = 0;
    let mut right = meta.num_restarts;

    while left < right {
        let mid = left + (right - left) / 2;
        if key_transform(restart_key(data, meta, mid)?) < target {
            left = mid + 1;
        } else {
            right = mid;
        }
    }

    if left >= meta.num_restarts {
        Ok(meta.num_restarts - 1)
    } else if key_transform(restart_key(data, meta, left)?) == target || left == 0 {
        Ok(left)
    } else {
        Ok(left - 1)
    }
}

/// Stored key at restart entry `idx`. Fast path for a single-byte
/// `[shared=0][non_shared]` header (`buf[0] == 0 && buf[1] & 0x80 == 0`) skips
/// the value-length varint decode the binary search doesn't need; otherwise
/// falls back to a full decode via [`key_at_restart`].
fn restart_key<'a>(data: &'a [u8], meta: &BlockMeta, idx: usize) -> Result<&'a [u8]> {
    let entries = &data[..meta.entries_end];
    let off = meta.restart_offset(data, idx)?;
    if off >= entries.len() {
        return Err(Error::Format("restart offset out of bounds".into()));
    }
    let buf = &entries[off..];
    if buf.len() >= 2 && buf[0] == 0 && buf[1] & 0x80 == 0 {
        let key_len = buf[1] as usize;
        let header_skip = if meta.value_delta_encoded {
            2
        } else if buf.len() >= 3 && buf[2] & 0x80 == 0 {
            3
        } else {
            let (_, n1) = decode_varint64(buf)?;
            let (_, n2) = decode_varint64(&buf[n1..])?;
            let (_, n3) = decode_varint64(&buf[n1 + n2..])?;
            n1 + n2 + n3
        };
        let key_start = off + header_skip;
        if key_start + key_len > entries.len() {
            return Err(Error::Format("restart key extends beyond block".into()));
        }
        Ok(&entries[key_start..key_start + key_len])
    } else {
        key_at_restart(data, meta, idx)
    }
}

/// Full key at restart entry `idx` via a complete entry decode
/// (`shared_len` must be 0 at a restart point).
pub(super) fn key_at_restart<'a>(
    data: &'a [u8],
    meta: &BlockMeta,
    restart_idx: usize,
) -> Result<&'a [u8]> {
    let offset = meta.restart_offset(data, restart_idx)?;
    let (shared_len, key_delta, _, _) = decode_entry(&data[..meta.entries_end], offset, meta)?;
    if shared_len != 0 {
        return Err(Error::Format(
            "restart point has non-zero shared length".into(),
        ));
    }
    Ok(key_delta)
}

pub(super) fn decode_entry<'a>(
    entries: &'a [u8],
    offset: usize,
    meta: &BlockMeta,
) -> Result<(usize, &'a [u8], &'a [u8], usize)> {
    if offset >= entries.len() {
        return Err(Error::Format("entry offset out of bounds".into()));
    }
    if meta.value_delta_encoded {
        decode_entry_delta(entries, offset, meta)
    } else {
        decode_entry_standard(entries, offset)
    }
}

#[inline]
fn decode_entry_standard(entries: &[u8], offset: usize) -> Result<(usize, &[u8], &[u8], usize)> {
    let buf = &entries[offset..];
    // Fast path: the three header varints each fit in one byte (the common case
    // for typical key/value sizes), so skip the general varint decode.
    let (shared_len, non_shared_len, value_len, header_len) =
        if buf.len() >= 3 && (buf[0] | buf[1] | buf[2]) & 0x80 == 0 {
            (buf[0] as usize, buf[1] as usize, buf[2] as usize, 3)
        } else {
            let (shared, n1) = decode_varint64(buf)?;
            let (non_shared, n2) = decode_varint64(&buf[n1..])?;
            let (value, n3) = decode_varint64(&buf[n1 + n2..])?;
            (
                shared as usize,
                non_shared as usize,
                value as usize,
                n1 + n2 + n3,
            )
        };

    let key_start = header_len;
    let key_end = key_start
        .checked_add(non_shared_len)
        .ok_or_else(|| Error::Format("entry key length overflow".into()))?;
    let val_start = key_end;
    let val_end = val_start
        .checked_add(value_len)
        .ok_or_else(|| Error::Format("entry value length overflow".into()))?;

    let next_offset = offset
        .checked_add(val_end)
        .ok_or_else(|| Error::Format("entry offset overflow".into()))?;
    if next_offset > entries.len() {
        return Err(Error::Format("entry extends beyond block".into()));
    }

    Ok((
        shared_len,
        &buf[key_start..key_end],
        &buf[val_start..val_end],
        next_offset,
    ))
}

fn decode_entry_delta<'a>(
    entries: &'a [u8],
    offset: usize,
    meta: &BlockMeta,
) -> Result<(usize, &'a [u8], &'a [u8], usize)> {
    let buf = &entries[offset..];
    let (shared_len, n1) = decode_varint64(buf)?;
    let (non_shared_len, n2) = decode_varint64(&buf[n1..])?;

    let header_len = n1 + n2;
    let shared_len = shared_len as usize;
    let non_shared_len = non_shared_len as usize;

    let key_start = header_len;
    let key_end = key_start
        .checked_add(non_shared_len)
        .ok_or_else(|| Error::Format("entry key length overflow".into()))?;

    let abs_key_end = offset
        .checked_add(key_end)
        .ok_or_else(|| Error::Format("entry key offset overflow".into()))?;
    if abs_key_end > entries.len() {
        return Err(Error::Format("entry key extends beyond block".into()));
    }

    let val_start = key_end;
    let val_end = if shared_len == 0 {
        let (_, v1) = decode_varint64(&buf[val_start..])?;
        let (_, v2) = decode_varint64(&buf[val_start + v1..])?;
        val_start + v1 + v2
    } else {
        let (_, v1) = decode_varint64(&buf[val_start..])?;
        val_start + v1
    };
    let val_end = if meta.index_values_include_first_key {
        let (first_key_len, len_len) = decode_varint64(&buf[val_end..])?;
        let first_key_end = val_end
            .checked_add(len_len)
            .and_then(|off| off.checked_add(first_key_len as usize))
            .ok_or_else(|| Error::Format("index value first key length overflow".into()))?;
        if first_key_end > buf.len() {
            return Err(Error::Format(
                "index value first key extends beyond block".into(),
            ));
        }
        first_key_end
    } else {
        val_end
    };

    let next_offset = offset
        .checked_add(val_end)
        .ok_or_else(|| Error::Format("entry value offset overflow".into()))?;
    if next_offset > entries.len() {
        return Err(Error::Format("entry value extends beyond block".into()));
    }

    Ok((
        shared_len,
        &buf[key_start..key_end],
        &buf[val_start..val_end],
        next_offset,
    ))
}

#[inline]
pub(super) fn extend_reconstructed_key(
    key: &mut Vec<u8>,
    shared_len: usize,
    key_delta: &[u8],
) -> Result<()> {
    if shared_len > key.len() {
        return Err(Error::Format(
            "entry shared prefix longer than previous key".into(),
        ));
    }
    key.truncate(shared_len);
    key.extend_from_slice(key_delta);
    Ok(())
}

fn unpack_value_preferred_seqno(value: &[u8]) -> Result<&[u8]> {
    value
        .get(
            ..value
                .len()
                .checked_sub(8)
                .ok_or_else(|| Error::Format("value-preferred-seqno payload too short".into()))?,
        )
        .ok_or_else(|| Error::Format("value-preferred-seqno payload too short".into()))
}

fn unpack_wide_column_default_value(mut value: &[u8]) -> Result<&[u8]> {
    let (version, n1) = decode_varint64(value)?;
    value = &value[n1..];
    if version > 1 {
        return Err(Error::Format(format!(
            "unsupported wide-column version: {version}"
        )));
    }

    let (num_columns, n2) = decode_varint64(value)?;
    value = &value[n2..];
    let num_columns = usize::try_from(num_columns)
        .map_err(|_| Error::Format("wide-column column count too large".into()))?;
    if num_columns > value.len() / 2 {
        return Err(Error::Format(
            "wide-column column count exceeds payload".into(),
        ));
    }

    let mut default_value_offset = None;
    let mut payload_offset = 0usize;
    let mut previous_name: Option<&[u8]> = None;

    for _ in 0..num_columns {
        let (name_len, n_name_len) = decode_varint64(value)?;
        value = &value[n_name_len..];
        let name_len = usize::try_from(name_len)
            .map_err(|_| Error::Format("wide-column name too long".into()))?;
        let name = value
            .get(..name_len)
            .ok_or_else(|| Error::Format("wide-column name extends beyond payload".into()))?;
        value = &value[name_len..];

        if previous_name.is_some_and(|prev| prev >= name) {
            return Err(Error::Format("wide columns out of order".into()));
        }
        previous_name = Some(name);

        let (value_size, n_value_size) = decode_varint64(value)?;
        value = &value[n_value_size..];
        let value_size = usize::try_from(value_size)
            .map_err(|_| Error::Format("wide-column value too long".into()))?;

        if default_value_offset.is_none() && name.is_empty() {
            default_value_offset = Some((payload_offset, value_size));
        }

        payload_offset = payload_offset
            .checked_add(value_size)
            .ok_or_else(|| Error::Format("wide-column payload offset overflow".into()))?;
    }

    let data = value;
    if payload_offset > data.len() {
        return Err(Error::Format(
            "wide-column value payload extends beyond block".into(),
        ));
    }

    if let Some((offset, len)) = default_value_offset {
        let end = offset
            .checked_add(len)
            .ok_or_else(|| Error::Format("wide-column payload offset overflow".into()))?;
        return data.get(offset..end).ok_or_else(|| {
            Error::Format("default wide-column value extends beyond payload".into())
        });
    }

    Ok(&data[..0])
}
