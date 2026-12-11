//! SCAN command execution.
//!
//! SCAN MATCH applies a Valkey-style glob to the full `keyspace:raw_key` byte
//! string of each candidate key. The colon between keyspace and raw key has no
//! special meaning to the matcher — it is just a literal byte that happens to
//! be the storage partition boundary in brr.
//!
//! For efficiency we derive the longest literal prefix of the pattern (bytes up
//! to the first glob metacharacter or escape) and use it to prune iteration:
//!
//! - If the literal prefix contains a `:`, the bytes before that colon pin the
//!   keyspace name — only that keyspace can contain matching keys. We open it
//!   directly and skip the cross-keyspace iterator entirely.
//! - Otherwise the literal prefix bounds the *start* of the keyspace name, so
//!   we iterate keyspaces in stable keyspace-ID order and skip those whose name does
//!   not start with the prefix.
//!
//! In both cases each returned key is then verified by running [`glob_match`]
//! against its full `keyspace:raw_key` bytes, so pruning is always conservative
//! and pattern semantics match Valkey.

use brr_protocol::RespValue;
use brr_storage::access::{KeyspaceAccess, KeyspaceScanState, KeyspaceScanner};
use brr_storage::{KeyspaceIdentifier, KeyspaceScanCursor, PositionedKeyspaceScanResult};

use super::access_err_to_resp;
use crate::resp_protocol_server::scan::{
    glob_match, longest_literal_prefix, ScanCursor, SCAN_BATCH_LIMIT, SCAN_DEFAULT_COUNT,
    SCAN_MAX_COUNT,
};
use crate::resp_protocol_server::ServerState;

pub(super) async fn execute_scan<S: KeyspaceAccess>(
    state: &ServerState,
    cursor: &[u8],
    match_pattern: Option<&[u8]>,
    count: Option<u64>,
    stores: &S,
) -> RespValue {
    let Some(pattern) = match_pattern else {
        return execute_scan_multi_keyspace(state, cursor, b"", None, count, stores).await;
    };

    let prefix = longest_literal_prefix(pattern);

    if let Some(colon_pos) = prefix.iter().position(|&b| b == b':') {
        let keyspace_bytes = &prefix[..colon_pos];
        let Ok(keyspace) = std::str::from_utf8(keyspace_bytes) else {
            // Keyspace names are UTF-8 strings; a non-UTF-8 literal prefix cannot
            // match any active keyspace name, so no key can match the pattern.
            return scan_response(None, Vec::new());
        };
        execute_scan_single_keyspace(state, cursor, keyspace, pattern, count, stores).await
    } else {
        execute_scan_multi_keyspace(state, cursor, prefix, Some(pattern), count, stores).await
    }
}

async fn execute_scan_single_keyspace<S: KeyspaceAccess>(
    _state: &ServerState,
    cursor: &[u8],
    keyspace: &str,
    pattern: &[u8],
    count: Option<u64>,
    stores: &S,
) -> RespValue {
    let Some(scanner) = stores.scan(keyspace) else {
        return scan_response(None, Vec::new());
    };
    let scan_state = scanner.scan_state();

    let current_cursor = match decode_keyspace_cursor(cursor, &scanner) {
        Ok(cursor) => cursor,
        Err(resp) => return resp,
    };

    let scan_limit = match effective_scan_count(count) {
        Ok(scan_limit) => scan_limit,
        Err(resp) => return resp,
    };
    // Trivial patterns (e.g. `ns:*`) match every key in the keyspace, so
    // we can size each storage batch to the client's COUNT hint instead of
    // over-fetching SCAN_BATCH_LIMIT keys we'd return unfiltered anyway.
    let trivial = is_trivial_after(pattern, keyspace.len() + 1);

    let mut result_keys = Vec::new();
    let mut keyspace_cursor = current_cursor;

    loop {
        let batch_size = if trivial {
            (scan_limit - result_keys.len()).min(SCAN_BATCH_LIMIT)
        } else {
            SCAN_BATCH_LIMIT
        };
        let result = match scanner.scan_positioned(keyspace_cursor, batch_size).await {
            Ok(result) => result,
            Err(e) => return access_err_to_resp(&e),
        };

        append_matches(keyspace, &result, Some(pattern), &mut result_keys);

        match result.next {
            Some(next) => {
                if result_keys.len() >= scan_limit {
                    return scan_response(
                        Some(ScanCursor {
                            keyspace_id: scan_state.keyspace_identifier.as_u16(),
                            version: scanner.cursor_version(next),
                            keyspace_cursor: next,
                        }),
                        result_keys,
                    );
                }
                keyspace_cursor = next;
            }
            None => return scan_response(None, result_keys),
        }
    }
}

/// Returns `true` if the bytes of `pattern` starting at `from` are one or more
/// `*` characters. When that's the case, the pattern's match set —
/// once the literal prefix up to `from` has been consumed — is "any byte
/// sequence", so any candidate key whose full name matches that prefix also
/// matches the full pattern, with no need for a second `glob_match` pass.
fn is_trivial_after(pattern: &[u8], from: usize) -> bool {
    pattern
        .get(from..)
        .is_some_and(|tail| !tail.is_empty() && tail.iter().all(|&b| b == b'*'))
}

/// Iterate every active keyspace whose name starts with `keyspace_name_prefix`,
/// in stable keyspace-ID order. When `pattern` is `Some`, each candidate key's full
/// `keyspace:raw_key` form is verified against the pattern via [`glob_match`]
/// before being returned. An empty prefix matches every keyspace.
async fn execute_scan_multi_keyspace<S: KeyspaceAccess>(
    _state: &ServerState,
    cursor: &[u8],
    keyspace_name_prefix: &[u8],
    pattern: Option<&[u8]>,
    count: Option<u64>,
    stores: &S,
) -> RespValue {
    let entries = stores.scan_entries_by_id();
    if entries.is_empty() {
        return scan_response(None, Vec::new());
    }

    let scan_limit = match effective_scan_count(count) {
        Ok(scan_limit) => scan_limit,
        Err(resp) => return resp,
    };
    let (mut idx, mut keyspace_cursor, mut resume_version) =
        match decode_all_keyspaces_cursor(cursor, &entries) {
            Ok(position) => position,
            Err(resp) => return resp,
        };

    // A pattern is "trivial" here when its tail past the literal keyspace-name
    // prefix is all `*` — i.e. it accepts any byte sequence after that prefix.
    // Every key in every keyspace whose name starts with the prefix is then a
    // guaranteed match, so we can right-size batches to COUNT rather than
    // over-fetching SCAN_BATCH_LIMIT keys per call. `None` (no MATCH at all)
    // is the most trivial case of all.
    let trivial = pattern.is_none_or(|p| is_trivial_after(p, keyspace_name_prefix.len()));

    let mut result_keys = Vec::new();

    let mut next_cursor_version = None;
    while idx < entries.len() && result_keys.len() < scan_limit {
        let (_id, keyspace, _scan_state) = &entries[idx];

        if !keyspace.as_bytes().starts_with(keyspace_name_prefix) {
            idx += 1;
            keyspace_cursor = KeyspaceScanCursor::START;
            resume_version = None;
            next_cursor_version = None;
            continue;
        }

        let Some(scanner) = stores.scan(keyspace) else {
            idx += 1;
            keyspace_cursor = KeyspaceScanCursor::START;
            resume_version = None;
            next_cursor_version = None;
            continue;
        };

        if let Some(version) = resume_version.take() {
            keyspace_cursor = scanner.resume_cursor(keyspace_cursor, version);
        }
        let batch_size = if trivial {
            (scan_limit - result_keys.len()).min(SCAN_BATCH_LIMIT)
        } else {
            SCAN_BATCH_LIMIT
        };
        let result = match scanner.scan_positioned(keyspace_cursor, batch_size).await {
            Ok(result) => result,
            Err(e) => return access_err_to_resp(&e),
        };

        append_matches(keyspace, &result, pattern, &mut result_keys);

        match result.next {
            Some(next) => {
                next_cursor_version = Some(scanner.cursor_version(next));
                keyspace_cursor = next;
            }
            None => {
                idx += 1;
                keyspace_cursor = KeyspaceScanCursor::START;
                next_cursor_version = None;
            }
        }
    }

    // We exited either because we ran out of keyspaces or because we hit the
    // result-count limit. In the latter case, find the next keyspace that
    // matches `keyspace_name_prefix` and encode a resume cursor pointing at it
    // (or at the partial position inside the current keyspace).
    while idx < entries.len() && !entries[idx].1.as_bytes().starts_with(keyspace_name_prefix) {
        idx += 1;
        keyspace_cursor = KeyspaceScanCursor::START;
        next_cursor_version = None;
    }

    if idx < entries.len() {
        let (_, _, scan_state) = &entries[idx];
        return scan_response(
            Some(ScanCursor {
                keyspace_id: scan_state.keyspace_identifier.as_u16(),
                version: next_cursor_version.unwrap_or_else(|| scan_state.scan_version()),
                keyspace_cursor,
            }),
            result_keys,
        );
    }

    scan_response(None, result_keys)
}

fn effective_scan_count(count: Option<u64>) -> Result<usize, RespValue> {
    let count = count.unwrap_or(SCAN_DEFAULT_COUNT).max(1);
    if count > SCAN_MAX_COUNT {
        return Err(RespValue::error(format!(
            "ERR SCAN COUNT exceeds maximum {SCAN_MAX_COUNT}"
        )));
    }
    Ok(count as usize)
}

fn decode_keyspace_cursor<S: KeyspaceScanner>(
    cursor: &[u8],
    scanner: &S,
) -> Result<KeyspaceScanCursor, RespValue> {
    match ScanCursor::decode(cursor)? {
        None => Ok(KeyspaceScanCursor::START),
        Some(cursor) if cursor.keyspace_id != scanner.scan_state().keyspace_identifier.as_u16() => {
            Err(RespValue::error("ERR invalid cursor".to_string()))
        }
        Some(cursor) => Ok(scanner.resume_cursor(cursor.keyspace_cursor, cursor.version)),
    }
}

fn decode_all_keyspaces_cursor(
    cursor: &[u8],
    entries: &[(KeyspaceIdentifier, String, KeyspaceScanState)],
) -> Result<(usize, KeyspaceScanCursor, Option<u8>), RespValue> {
    let Some(cursor) = ScanCursor::decode(cursor)? else {
        return Ok((0, KeyspaceScanCursor::START, None));
    };
    let start_idx = entries.partition_point(|(id, _, _)| id.as_u16() < cursor.keyspace_id);
    if start_idx >= entries.len() {
        return Ok((entries.len(), KeyspaceScanCursor::START, None));
    }
    if entries[start_idx].0.as_u16() != cursor.keyspace_id {
        return Ok((start_idx, KeyspaceScanCursor::START, None));
    }
    // Resolve the generation through the same scanner that executes the read.
    Ok((start_idx, cursor.keyspace_cursor, Some(cursor.version)))
}

/// Append every key from `result` whose full `keyspace:raw_key` form matches
/// `pattern` (or all of them if `pattern` is `None`) to `output`.
///
/// The full key is built in a reusable scratch buffer so non-matching keys do
/// not allocate; only matched keys are cloned into `output`.
fn append_matches(
    keyspace: &str,
    result: &PositionedKeyspaceScanResult,
    pattern: Option<&[u8]>,
    output: &mut Vec<Vec<u8>>,
) {
    let prefix_len = keyspace.len() + 1;
    let mut scratch: Vec<u8> = Vec::with_capacity(prefix_len + 64);
    scratch.extend_from_slice(keyspace.as_bytes());
    scratch.push(b':');

    for raw_key in &result.keys {
        scratch.truncate(prefix_len);
        scratch.extend_from_slice(raw_key);

        if let Some(p) = pattern {
            if !glob_match(p, &scratch) {
                continue;
            }
        }

        output.push(scratch.clone());
    }
}

fn scan_response(next_cursor: Option<ScanCursor>, keys: Vec<Vec<u8>>) -> RespValue {
    let cursor = next_cursor.map_or_else(|| b"0".to_vec(), ScanCursor::encode);
    RespValue::array(vec![
        RespValue::bulk(cursor),
        RespValue::array(keys.into_iter().map(RespValue::bulk).collect()),
    ])
}

#[cfg(test)]
mod tests;
