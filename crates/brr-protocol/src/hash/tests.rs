use super::*;

#[test]
fn hash_tag_extraction() {
    // No `{`, no `}` after `{`, or empty `{}` — use the whole key.
    assert_eq!(extract_hash_tag(b""), b"");
    assert_eq!(extract_hash_tag(b"foo"), b"foo");
    assert_eq!(extract_hash_tag(b"ns:user:123"), b"ns:user:123");
    assert_eq!(extract_hash_tag(b"}"), b"}");
    assert_eq!(extract_hash_tag(b"a}b{c"), b"a}b{c"); // `}` before `{`, no close after
    assert_eq!(extract_hash_tag(b"{foo"), b"{foo");
    assert_eq!(extract_hash_tag(b"{}"), b"{}");
    assert_eq!(extract_hash_tag(b"{}foo"), b"{}foo");
    assert_eq!(extract_hash_tag(b"foo{}bar"), b"foo{}bar");

    // Non-empty `{...}` — return the inner bytes.
    assert_eq!(extract_hash_tag(b"{user}:123"), b"user");
    assert_eq!(extract_hash_tag(b"ns:{user:123}:profile"), b"user:123");
    assert_eq!(extract_hash_tag(b"{foo}bar{baz}"), b"foo"); // first `{...}` wins
    assert_eq!(extract_hash_tag(b"{a}}b"), b"a"); // first `}` closes
}

/// Slots verified with `redis-cli CLUSTER KEYSLOT <key>` against a real
/// Valkey cluster.
#[test]
fn matches_redis_cli() {
    assert_eq!(compute_slot(b"foo"), 12182);
    assert_eq!(compute_slot(b"bar"), 5061);
    assert_eq!(compute_slot(b"hello"), 866);
    assert_eq!(compute_slot(b"{user:1000}"), 1649);
    assert_eq!(
        compute_slot(b"locos_user_sent_stats_aggregate:62220797"),
        101,
    );
}

/// Keys sharing a hash tag always share a slot.
#[test]
fn hash_tag_colocates() {
    let base = compute_slot(b"user:123");
    assert_eq!(compute_slot(b"{user:123}:profile"), base);
    assert_eq!(compute_slot(b"{user:123}:settings"), base);
    assert_eq!(compute_slot(b"prefix:{user:123}:data"), base);
}

/// CRC-16/XMODEM catalogue check value pins the algorithm identity.
#[test]
fn crc_algorithm_identity() {
    assert_eq!(CLUSTER_CRC.checksum(b"123456789"), 0x31C3);
}
