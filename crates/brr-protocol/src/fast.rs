//! Zero-copy RESP command parser.
//!
//! Parses commands directly from the input buffer, returning borrowed
//! `&[u8]` slices instead of allocating `Vec<u8>`. This is the parser the
//! server reads requests with. It returns `None` for incomplete frames, which
//! need more data, and also for most malformed ones, which it does not tell
//! apart.

use smallvec::SmallVec;

use crate::command::{Command, CommandError};

/// Maximum number of command arguments parsed without a heap allocation.
///
/// Sized to cover every fixed-arity command (GET is 2, the widest inline
/// command — `SCAN <cursor> MATCH <pat> COUNT <n>` — is 6). Variadic commands
/// (`MGET`/`EXISTS`) with more keys than this spill to a temporary `Vec`.
const INLINE_ARGS: usize = 8;

/// Parse one RESP command from the buffer without allocating key data.
///
/// Returns `None` if the buffer does not start with a complete RESP array of
/// bulk strings: either it needs more data, or the frame is malformed and more
/// data will not help. Returns `Some((result, consumed))` when a complete
/// frame is found — `result` is either a parsed `Command` or an error
/// for invalid/unknown commands.
pub fn parse_command(buf: &[u8]) -> Option<(Result<Command<'_>, CommandError>, usize)> {
    // RESP array: *<count>\r\n
    if buf.first() != Some(&b'*') {
        return None;
    }
    let (count, header_len) = parse_small_int(&buf[1..])?;
    let mut pos = 1 + header_len;

    if count == 0 {
        return Some((Err(CommandError::new("expected non-empty array")), pos));
    }

    // The smallest bulk string element, an empty one, is 6 bytes
    // (`$0\r\n\r\n`), so a buffer holding fewer than 6 bytes per element is
    // incomplete. Returning here also keeps the reservation below bounded by
    // the bytes received, not by an untrusted header.
    let remaining = buf.len().saturating_sub(pos);
    if count > remaining / 6 {
        return None; // incomplete
    }

    // Parse all elements as bulk strings. If any element is incomplete,
    // the entire frame is incomplete — return None.
    //
    // The overwhelming majority of commands carry only a handful of arguments
    // (GET has 2), so collect them into a `SmallVec` that stays on the stack
    // for up to `INLINE_ARGS` elements — no heap allocation on the hot path.
    // Only wide commands (large MGET / EXISTS) spill to the heap.
    let mut args: SmallVec<[&[u8]; INLINE_ARGS]> = SmallVec::with_capacity(count);
    for _ in 0..count {
        let (data, consumed) = parse_bulk_ref(&buf[pos..])?;
        pos += consumed;
        args.push(data);
    }

    // Dispatch via shared logic in Command::from_args.
    Some((Command::from_args(&args), pos))
}

/// Parse a positive integer followed by `\r\n`.
///
/// Returns `(value, consumed_bytes)` where consumed includes the `\r\n`.
fn parse_small_int(buf: &[u8]) -> Option<(usize, usize)> {
    let crlf_pos = find_crlf(buf)?;
    // Fast integer parsing — avoid str conversion for small numbers.
    let mut n: usize = 0;
    for &b in &buf[..crlf_pos] {
        if !b.is_ascii_digit() {
            return None;
        }
        n = n.checked_mul(10)?.checked_add((b - b'0') as usize)?;
    }
    Some((n, crlf_pos + 2))
}

/// Parse a RESP bulk string, returning a borrowed slice of the data.
///
/// Expects `$<len>\r\n<data>\r\n` at the start of `buf`.
/// Returns `(data_slice, total_consumed_bytes)`.
fn parse_bulk_ref(buf: &[u8]) -> Option<(&[u8], usize)> {
    if buf.first() != Some(&b'$') {
        return None;
    }
    let (len, header_len) = parse_small_int(&buf[1..])?;
    let data_start = 1 + header_len;
    let data_end = data_start.checked_add(len)?;
    let total = data_end.checked_add(2)?; // trailing \r\n
    if buf.len() < total {
        return None;
    }
    if buf[data_end] != b'\r' || buf[data_end + 1] != b'\n' {
        return None;
    }
    Some((&buf[data_start..data_end], total))
}

/// Find the byte offset of the first `\r\n` in `buf`.
#[inline]
fn find_crlf(buf: &[u8]) -> Option<usize> {
    // memchr would be faster but this is only scanning short headers
    // (command lengths, array counts) — typically < 10 bytes.
    (0..buf.len().saturating_sub(1)).find(|&i| buf[i] == b'\r' && buf[i + 1] == b'\n')
}

#[cfg(test)]
mod tests;
