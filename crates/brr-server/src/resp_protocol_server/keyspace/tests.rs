use super::*;

#[test]
fn parse_key_empty_input() {
    assert!(parse_key(b"").is_err());
}

#[test]
fn parse_key_empty_storage_key() {
    let (ns, key) = parse_key(b"bench:").unwrap();
    assert_eq!(ns, "bench");
    assert_eq!(key, b"");
}

#[test]
fn parse_key_multiple_colons_splits_at_first() {
    let (ns, key) = parse_key(b"bench:key:with:colons").unwrap();
    assert_eq!(ns, "bench");
    assert_eq!(key, b"key:with:colons");
}

#[test]
fn parse_key_non_utf8_keyspace() {
    let key = [0xff, 0xfe, b':', b'k'];
    assert!(parse_key(&key).is_err());
}

#[test]
fn parse_key_binary_storage_key() {
    let mut key = b"ns:".to_vec();
    key.extend_from_slice(&[0x00, 0xff, 0x80]);
    let (ns, storage_key) = parse_key(&key).unwrap();
    assert_eq!(ns, "ns");
    assert_eq!(storage_key, &[0x00, 0xff, 0x80]);
}

#[test]
fn routed_key_parses_slot_and_storage_key() {
    let routed = RoutedKey::parse(b"bench:key1").unwrap();
    assert_eq!(routed.keyspace(), "bench");
    assert_eq!(routed.storage_key(), b"key1");
    assert_eq!(routed.slot().get(), compute_slot(b"bench:key1"));
}

#[test]
fn parse_same_slot_keys_rejects_cross_slot() {
    let err = parse_same_slot_keys(&[&b"bench:key1"[..], &b"bench:key2"[..]]).unwrap_err();
    let RespValue::Error(msg) = err else {
        panic!("expected RESP error");
    };
    assert!(msg.contains("CROSSSLOT"));
}
