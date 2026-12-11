//! RocksDB internal key utilities.
//!
//! RocksDB stores keys as `[user_key][8-byte sequence_number + type]`.
//! The 8-byte trailer packs a 7-byte sequence number and 1-byte type.
//! The lowest byte of the trailer is the value type.

/// Minimum internal key overhead (8 bytes for seqno + type).
pub(crate) const INTERNAL_KEY_TRAILER_LEN: usize = 8;

/// RocksDB value type stored in the internal key trailer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    /// Key was deleted (`kTypeDeletion = 0x0`).
    Deletion,
    /// Key was deleted with a user-defined timestamp (`kTypeDeletionWithTimestamp = 0x14`).
    DeletionWithTimestamp,
    /// Key has a value (`kTypeValue = 0x1`).
    Value,
    /// Merge operand (`kTypeMerge = 0x2`).
    Merge,
    /// Single-key deletion (`kTypeSingleDeletion = 0x7`).
    SingleDeletion,
    /// Blob index reference (`kTypeBlobIndex = 0x11`).
    BlobIndex,
    /// Wide-column entity (`kTypeWideColumnEntity = 0x16`).
    WideColumnEntity,
    /// Value with a trailing packed preferred sequence number (`kTypeValuePreferredSeqno = 0x18`).
    ValuePreferredSeqno,
    /// Unrecognized type byte.
    Unknown(u8),
}

impl ValueType {
    /// Decode from the raw type byte (lowest byte of the 8-byte trailer).
    pub fn from_byte(b: u8) -> Self {
        match b {
            0x0 => Self::Deletion,
            0x1 => Self::Value,
            0x2 => Self::Merge,
            0x7 => Self::SingleDeletion,
            0x11 => Self::BlobIndex,
            0x14 => Self::DeletionWithTimestamp,
            0x16 => Self::WideColumnEntity,
            0x18 => Self::ValuePreferredSeqno,
            other => Self::Unknown(other),
        }
    }
}

/// Extract the user key from a RocksDB internal key by stripping the 8-byte trailer.
#[inline]
pub fn extract_user_key(internal_key: &[u8]) -> &[u8] {
    if internal_key.len() >= INTERNAL_KEY_TRAILER_LEN {
        &internal_key[..internal_key.len() - INTERNAL_KEY_TRAILER_LEN]
    } else {
        internal_key
    }
}

/// Extract the value type from a RocksDB internal key.
///
/// Returns `None` if the key is too short to contain a trailer.
#[inline]
pub fn extract_value_type(internal_key: &[u8]) -> Option<ValueType> {
    if internal_key.len() >= INTERNAL_KEY_TRAILER_LEN {
        // Trailer is the last 8 bytes, packed as `(seqno << 8) | type`.
        // The type is the lowest byte of the little-endian u64.
        let trailer_start = internal_key.len() - INTERNAL_KEY_TRAILER_LEN;
        Some(ValueType::from_byte(internal_key[trailer_start]))
    } else {
        None
    }
}

#[cfg(test)]
mod tests;
