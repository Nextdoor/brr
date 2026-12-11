//! Low-level encoding/decoding utilities for SST format.

use crate::error::{Error, Result};
use crate::format::{
    BlockHandle, ChecksumType, Footer, EXTENDED_MAGIC, FOOTER_LEN, FORMAT_VERSION_5,
    FORMAT_VERSION_6, FORMAT_VERSION_7, TABLE_MAGIC_NUMBER,
};

/// Decode a varint64 from the given slice.
///
/// Returns `(value, bytes_consumed)`.
#[inline]
pub fn decode_varint64(data: &[u8]) -> Result<(u64, usize)> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    // A valid varint64 is at most 10 bytes. Cap iteration to avoid
    // scanning a large corrupted buffer.
    let max_bytes = data.len().min(10);
    for (i, &byte) in data[..max_bytes].iter().enumerate() {
        if shift > 63 {
            return Err(Error::Format("varint too long".into()));
        }
        result |= u64::from(byte & 0x7F) << shift;
        if byte & 0x80 == 0 {
            return Ok((result, i + 1));
        }
        shift += 7;
    }
    Err(Error::Format("unterminated varint".into()))
}

#[inline]
fn zigzag_to_i64(value: u64) -> i64 {
    ((value >> 1) as i64) ^ (-((value & 1) as i64))
}

/// Decode a ZigZag-encoded signed varint64 from the given slice.
pub fn decode_varsignedint64(data: &[u8]) -> Result<(i64, usize)> {
    let (value, consumed) = decode_varint64(data)?;
    Ok((zigzag_to_i64(value), consumed))
}

/// Decode a `BlockHandle` (two consecutive varint64s: offset, size).
///
/// Returns `(handle, bytes_consumed)`.
pub fn decode_block_handle(data: &[u8]) -> Result<(BlockHandle, usize)> {
    let (offset, n1) = decode_varint64(data)?;
    let (size, n2) = decode_varint64(&data[n1..])?;
    Ok((BlockHandle { offset, size }, n1 + n2))
}

/// Parse the 53-byte footer at the end of an SST file.
///
/// Supports format_version 5 and 6:
/// - v5: handles stored as varint pairs in the footer
/// - v6: metaindex_size stored as fixed u32; index handle found via metaindex
pub fn decode_footer(data: &[u8], footer_offset: u64) -> Result<Footer> {
    if data.len() < FOOTER_LEN {
        return Err(Error::Format(format!(
            "footer too short: {} bytes (need {FOOTER_LEN})",
            data.len()
        )));
    }
    let footer = &data[data.len() - FOOTER_LEN..];

    // Last 8 bytes: magic number (little-endian)
    let magic = u64::from_le_bytes(footer[45..53].try_into().unwrap());
    if magic != TABLE_MAGIC_NUMBER {
        return Err(Error::Format(format!(
            "bad magic number: {magic:#018x}, expected {TABLE_MAGIC_NUMBER:#018x}"
        )));
    }

    // 4 bytes before magic: version
    let version = u32::from_le_bytes(footer[41..45].try_into().unwrap());
    if version != FORMAT_VERSION_5 && version != FORMAT_VERSION_6 && version != FORMAT_VERSION_7 {
        return Err(Error::Format(format!(
            "unsupported format version: {version}, expected {FORMAT_VERSION_5}, {FORMAT_VERSION_6}, or {FORMAT_VERSION_7}"
        )));
    }

    // First byte: checksum type
    let checksum_type = ChecksumType::from_byte(footer[0])?;

    if version >= FORMAT_VERSION_6 {
        decode_footer_v6(footer, checksum_type, version, footer_offset)
    } else {
        decode_footer_v5(footer, checksum_type, version)
    }
}

/// Parse format_version <= 5 footer.
///
/// Part2: `[metaindex handle varints][index handle varints][padding]` (40 bytes total)
fn decode_footer_v5(footer: &[u8], checksum_type: ChecksumType, version: u32) -> Result<Footer> {
    // Handles are stored back-to-back starting at byte 1
    let handles_data = &footer[1..41];
    let (metaindex_handle, n) = decode_block_handle(handles_data)?;
    let (index_handle, _) = decode_block_handle(&handles_data[n..])?;

    Ok(Footer {
        checksum_type,
        metaindex_handle,
        index_handle,
        version,
        base_context_checksum: 0,
    })
}

/// Parse format_version >= 6 footer.
///
/// Part2 layout:
///   `[4B ext_magic][4B footer_cksum][4B base_ctx_cksum][4B metaindex_size][24B padding]`
///
/// The index handle is NOT in the footer — it's found in the metaindex block
/// under the key `"rocksdb.index"`.
fn decode_footer_v6(
    footer: &[u8],
    checksum_type: ChecksumType,
    version: u32,
    footer_offset: u64,
) -> Result<Footer> {
    // Bytes 1..5: extended magic
    if footer[1..5] != EXTENDED_MAGIC {
        return Err(Error::Format(format!(
            "bad extended magic: {:02x?}, expected {:02x?}",
            &footer[1..5],
            EXTENDED_MAGIC
        )));
    }

    // Bytes 5..9: footer checksum (we skip verification for simplicity —
    // block-level checksums already protect data integrity)
    // let _footer_checksum = u32::from_le_bytes(footer[5..9].try_into().unwrap());

    // Bytes 9..13: base context checksum
    let base_context_checksum = u32::from_le_bytes(footer[9..13].try_into().unwrap());

    // Bytes 13..17: metaindex block size (u32 LE)
    let metaindex_size = u32::from_le_bytes(footer[13..17].try_into().unwrap()) as u64;

    // Metaindex block is immediately before the footer, minus block trailer (5
    // bytes). `metaindex_size` is read straight from the (untrusted) footer, so
    // a corrupt or malicious file can make it larger than the file itself —
    // guard the subtraction instead of underflowing (which panics under
    // overflow checks and wraps to a bogus offset otherwise).
    let block_trailer_size = 5u64;
    let metaindex_offset = footer_offset
        .checked_sub(block_trailer_size)
        .and_then(|end| end.checked_sub(metaindex_size))
        .ok_or_else(|| {
            Error::Format(format!(
                "metaindex size {metaindex_size} + block trailer exceeds footer offset \
                 {footer_offset}"
            ))
        })?;

    let metaindex_handle = BlockHandle {
        offset: metaindex_offset,
        size: metaindex_size,
    };

    Ok(Footer {
        checksum_type,
        metaindex_handle,
        index_handle: BlockHandle::NULL, // Must be found via metaindex
        version,
        base_context_checksum,
    })
}

#[cfg(test)]
mod tests;
