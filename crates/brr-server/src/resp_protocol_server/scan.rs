use brr_protocol::RespValue;
use brr_storage::KeyspaceScanCursor;

/// Default SCAN COUNT when not specified by the client.
pub(crate) const SCAN_DEFAULT_COUNT: u64 = 10;

/// Maximum SCAN COUNT accepted from clients.
///
/// Bulk-enumeration clients are bottlenecked by SCAN
/// round-trip overhead when their per-call batch is small, so we allow up to
/// 100k keys per call. The per-call wall time still grows roughly linearly
/// with batch size — concurrent read traffic will see worse tail latency when
/// a SCAN-heavy client is active.
pub(crate) const SCAN_MAX_COUNT: u64 = 100_000;

/// Maximum number of keys fetched from storage in a single internal batch.
/// Requests are still bounded by [`SCAN_MAX_COUNT`]; we iterate in batches of
/// this size until we have collected enough matching keys.
pub(crate) const SCAN_BATCH_LIMIT: usize = 4096;

/// Packed SCAN cursor exposed at the RESP protocol boundary.
///
/// Layout within the 64-bit payload:
/// - `[63:48]` keyspace serving ID (16 bits)
/// - `[47:43]` keyspace serving version (5 bits)
/// - `[42:0]` opaque storage-owned keyspace scan cursor (43 bits)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ScanCursor {
    pub keyspace_id: u16,
    pub version: u8,
    pub keyspace_cursor: KeyspaceScanCursor,
}

impl ScanCursor {
    const KEYSPACE_CURSOR_BITS: u32 = 43;
    const VERSION_BITS: u32 = 5;
    const KEYSPACE_ID_SHIFT: u32 = Self::KEYSPACE_CURSOR_BITS + Self::VERSION_BITS;
    const VERSION_SHIFT: u32 = Self::KEYSPACE_CURSOR_BITS;
    const KEYSPACE_CURSOR_MASK: u64 = (1u64 << Self::KEYSPACE_CURSOR_BITS) - 1;
    const VERSION_MASK: u64 = (1u64 << Self::VERSION_BITS) - 1;
    const VERSION_MASK_U8: u8 = (1u8 << Self::VERSION_BITS) - 1;

    fn from_raw(raw: u64) -> Option<Self> {
        let keyspace_id = (raw >> Self::KEYSPACE_ID_SHIFT) as u16;
        if keyspace_id == 0 {
            return None;
        }

        let version = ((raw >> Self::VERSION_SHIFT) & Self::VERSION_MASK) as u8;
        let keyspace_cursor = KeyspaceScanCursor::from_raw(raw & Self::KEYSPACE_CURSOR_MASK)?;

        Some(Self {
            keyspace_id,
            version,
            keyspace_cursor,
        })
    }

    fn to_raw(self) -> u64 {
        (u64::from(self.keyspace_id) << Self::KEYSPACE_ID_SHIFT)
            | (u64::from(self.version & Self::VERSION_MASK_U8) << Self::VERSION_SHIFT)
            | self.keyspace_cursor.to_raw()
    }

    pub(crate) fn decode(cursor: &[u8]) -> Result<Option<Self>, RespValue> {
        let cursor_str = std::str::from_utf8(cursor)
            .map_err(|_| RespValue::error("ERR invalid cursor".to_string()))?;
        let raw = cursor_str
            .parse::<u64>()
            .map_err(|_| RespValue::error("ERR invalid cursor".to_string()))?;

        if raw == 0 {
            return Ok(None);
        }

        Self::from_raw(raw)
            .map(Some)
            .ok_or_else(|| RespValue::error("ERR invalid cursor".to_string()))
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        self.to_raw().to_string().into_bytes()
    }
}

/// Returns the longest prefix of `pattern` that consists entirely of literal,
/// non-metacharacter bytes — i.e. bytes that, under Valkey glob semantics, must
/// appear verbatim at the start of any matching key.
///
/// `*`, `?`, `[`, and `\` all terminate the literal prefix: the first three
/// introduce a glob, and `\` is an escape that un-escapes the next byte (so the
/// raw `\` is not part of the match string).
///
/// The RESP layer uses this prefix to prune SCAN iteration. Pattern matching
/// itself still goes through [`glob_match`] against the full `keyspace:raw_key`
/// byte string, so this is purely an optimization.
pub(crate) fn longest_literal_prefix(pattern: &[u8]) -> &[u8] {
    let end = pattern
        .iter()
        .position(|&b| matches!(b, b'*' | b'?' | b'[' | b'\\'))
        .unwrap_or(pattern.len());
    &pattern[..end]
}

/// Match a key against a Valkey-style glob pattern.
///
/// Supports: `*` (any sequence), `?` (any single byte),
/// `[abc]` (character class), `[a-z]` (range), `\x` (escape).
pub(crate) fn glob_match(pattern: &[u8], key: &[u8]) -> bool {
    glob_match_inner(pattern, key, 0, 0)
}

fn glob_match_inner(pattern: &[u8], key: &[u8], mut pi: usize, mut ki: usize) -> bool {
    while pi < pattern.len() {
        match pattern[pi] {
            b'*' => {
                // Skip consecutive stars
                while pi < pattern.len() && pattern[pi] == b'*' {
                    pi += 1;
                }
                // Star at end matches everything
                if pi == pattern.len() {
                    return true;
                }
                // Try matching remaining pattern at each position
                while ki <= key.len() {
                    if glob_match_inner(pattern, key, pi, ki) {
                        return true;
                    }
                    ki += 1;
                }
                return false;
            }
            b'?' => {
                if ki >= key.len() {
                    return false;
                }
                pi += 1;
                ki += 1;
            }
            b'[' => {
                if ki >= key.len() {
                    return false;
                }
                pi += 1;
                let negate = pi < pattern.len() && pattern[pi] == b'^';
                if negate {
                    pi += 1;
                }
                let mut matched = false;
                let mut first = true;
                while pi < pattern.len() && (first || pattern[pi] != b']') {
                    first = false;
                    if pi + 2 < pattern.len() && pattern[pi + 1] == b'-' {
                        // Range: [a-z]
                        if key[ki] >= pattern[pi] && key[ki] <= pattern[pi + 2] {
                            matched = true;
                        }
                        pi += 3;
                    } else {
                        if key[ki] == pattern[pi] {
                            matched = true;
                        }
                        pi += 1;
                    }
                }
                if pi < pattern.len() {
                    pi += 1; // skip ']'
                }
                if matched == negate {
                    return false;
                }
                ki += 1;
            }
            b'\\' => {
                pi += 1;
                if pi >= pattern.len() || ki >= key.len() || pattern[pi] != key[ki] {
                    return false;
                }
                pi += 1;
                ki += 1;
            }
            c => {
                if ki >= key.len() || key[ki] != c {
                    return false;
                }
                pi += 1;
                ki += 1;
            }
        }
    }
    ki == key.len()
}

#[cfg(test)]
mod tests;
