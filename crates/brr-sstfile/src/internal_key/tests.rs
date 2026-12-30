use super::*;

#[test]
fn test_extract_user_key() {
    // user_key = "hello", trailer = 8 zero bytes
    let mut internal = b"hello".to_vec();
    internal.extend_from_slice(&[0u8; 8]);
    assert_eq!(extract_user_key(&internal), b"hello");
}

#[test]
fn test_extract_user_key_short() {
    // Key shorter than trailer — returned as-is
    let key = b"hi";
    assert_eq!(extract_user_key(key), b"hi");
}

#[test]
fn test_extract_user_key_exact_trailer() {
    // Key is exactly 8 bytes — user key is empty
    let key = [0u8; 8];
    assert_eq!(extract_user_key(&key), b"");
}

/// Build an internal key with the given user key and type byte.
fn make_internal_key(user_key: &[u8], type_byte: u8, seqno: u64) -> Vec<u8> {
    let mut key = user_key.to_vec();
    let trailer = (seqno << 8) | type_byte as u64;
    key.extend_from_slice(&trailer.to_le_bytes());
    key
}

#[test]
fn test_extract_value_type_value() {
    let key = make_internal_key(b"hello", 0x1, 42);
    assert_eq!(extract_value_type(&key), Some(ValueType::Value));
}

#[test]
fn test_extract_value_type_deletion() {
    let key = make_internal_key(b"hello", 0x0, 42);
    assert_eq!(extract_value_type(&key), Some(ValueType::Deletion));
}

#[test]
fn test_extract_value_type_single_deletion() {
    let key = make_internal_key(b"hello", 0x7, 42);
    assert_eq!(extract_value_type(&key), Some(ValueType::SingleDeletion));
}

#[test]
fn test_extract_value_type_deletion_with_timestamp() {
    let key = make_internal_key(b"hello", 0x14, 42);
    assert_eq!(
        extract_value_type(&key),
        Some(ValueType::DeletionWithTimestamp)
    );
}

#[test]
fn test_extract_value_type_merge() {
    let key = make_internal_key(b"hello", 0x2, 42);
    assert_eq!(extract_value_type(&key), Some(ValueType::Merge));
}

#[test]
fn test_extract_value_type_value_preferred_seqno() {
    let key = make_internal_key(b"hello", 0x18, 42);
    assert_eq!(
        extract_value_type(&key),
        Some(ValueType::ValuePreferredSeqno)
    );
}

#[test]
fn test_extract_value_type_wide_column_entity() {
    let key = make_internal_key(b"hello", 0x16, 42);
    assert_eq!(extract_value_type(&key), Some(ValueType::WideColumnEntity));
}

#[test]
fn test_extract_value_type_short_key() {
    assert_eq!(extract_value_type(b"hi"), None);
}

#[test]
fn test_extract_value_type_exact_trailer() {
    // An empty user key is legal, so the key is only its 8-byte trailer.
    let key = make_internal_key(b"", 0x0, 7);
    assert_eq!(key.len(), INTERNAL_KEY_TRAILER_LEN);
    assert_eq!(extract_value_type(&key), Some(ValueType::Deletion));
    assert_eq!(extract_value_type(&key[1..]), None);
}
