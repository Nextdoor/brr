use super::*;

// ---- glob_match unit tests ----

#[test]
fn test_glob_match_star() {
    assert!(glob_match(b"*", b"anything"));
    assert!(glob_match(b"*", b""));
    assert!(glob_match(b"pre*", b"prefix"));
    assert!(glob_match(b"*fix", b"suffix"));
    assert!(glob_match(b"*mid*", b"has-middle-part"));
    assert!(!glob_match(b"pre*", b"other"));
}

#[test]
fn test_glob_match_question() {
    assert!(glob_match(b"a?c", b"abc"));
    assert!(glob_match(b"?", b"x"));
    assert!(!glob_match(b"?", b""));
    assert!(!glob_match(b"?", b"xy"));
}

#[test]
fn test_glob_match_bracket() {
    assert!(glob_match(b"[abc]", b"a"));
    assert!(glob_match(b"[abc]", b"c"));
    assert!(!glob_match(b"[abc]", b"d"));
    assert!(glob_match(b"[a-z]", b"m"));
    assert!(!glob_match(b"[a-z]", b"A"));
}

#[test]
fn test_glob_match_literal() {
    assert!(glob_match(b"exact", b"exact"));
    assert!(!glob_match(b"exact", b"not"));
    assert!(!glob_match(b"exact", b"exactt"));
}

#[test]
fn test_glob_match_escape() {
    assert!(glob_match(b"hello\\*world", b"hello*world"));
    assert!(!glob_match(b"hello\\*world", b"helloXworld"));
}

#[test]
fn test_glob_match_negate_bracket() {
    assert!(!glob_match(b"[^abc]", b"a"));
    assert!(glob_match(b"[^abc]", b"d"));
}

#[test]
fn test_glob_match_combined_patterns() {
    assert!(glob_match(b"user:*:profile", b"user:123:profile"));
    assert!(!glob_match(b"user:*:profile", b"user:123:settings"));
    assert!(glob_match(b"k???", b"key1"));
    assert!(!glob_match(b"k???", b"ke"));
}

// ---- longest_literal_prefix tests ----

#[test]
fn test_longest_literal_prefix_no_metachars() {
    assert_eq!(longest_literal_prefix(b""), b"");
    assert_eq!(longest_literal_prefix(b"user_stats"), b"user_stats");
    assert_eq!(longest_literal_prefix(b"ns:foo"), b"ns:foo");
}

#[test]
fn test_longest_literal_prefix_each_metachar_terminates() {
    assert_eq!(longest_literal_prefix(b"user_stats*"), b"user_stats");
    assert_eq!(longest_literal_prefix(b"user_?tats"), b"user_");
    assert_eq!(longest_literal_prefix(b"user_[abc]"), b"user_");
    // Backslash terminates too, because `\X` un-escapes to `X` — the raw `\`
    // is not part of the matched string, so it can't be used as a literal
    // prefix without re-running the un-escape.
    assert_eq!(longest_literal_prefix(b"user_\\*"), b"user_");
}

#[test]
fn test_longest_literal_prefix_leading_metachar_yields_empty() {
    assert_eq!(longest_literal_prefix(b"*foo"), b"");
    assert_eq!(longest_literal_prefix(b"?foo"), b"");
    assert_eq!(longest_literal_prefix(b"[a-z]foo"), b"");
}

#[test]
fn test_longest_literal_prefix_colon_is_not_a_metachar() {
    // `:` has no special meaning to Valkey's matcher — it's a literal byte
    // that happens to be the keyspace separator in brr.
    assert_eq!(longest_literal_prefix(b"ns:foo*"), b"ns:foo");
    assert_eq!(longest_literal_prefix(b"a:b:c*d"), b"a:b:c");
}

// ---- packed cursor tests ----

#[test]
fn test_scan_cursor_roundtrip() {
    let cursor = ScanCursor {
        keyspace_id: 42,
        version: 7,
        keyspace_cursor: KeyspaceScanCursor::from_raw(0x12344).unwrap(),
    };

    let encoded = cursor.encode();
    let decoded = ScanCursor::decode(&encoded).unwrap().unwrap();
    assert_eq!(decoded, cursor);
}

#[test]
fn test_scan_cursor_zero_means_start() {
    assert_eq!(ScanCursor::decode(b"0").unwrap(), None);
}

#[test]
fn test_scan_cursor_rejects_zero_keyspace_id() {
    let raw = KeyspaceScanCursor::START.to_raw();
    assert!(ScanCursor::from_raw(raw).is_none());
}

#[test]
fn test_scan_cursor_rejects_non_decimal_payload() {
    assert!(ScanCursor::decode(b"not-decimal").is_err());
}
