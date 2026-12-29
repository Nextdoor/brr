//! RESP protocol parser (RESP2 + RESP3).
//!
//! Decodes any RESP value into an owned [`RespValue`]. The server does not use
//! it: it reads requests with [`parse_command`](crate::parse_command). This is
//! the decoder that tests, benchmarks and fuzz targets use.

use crate::RespValue;
use bytes::BytesMut;

/// RESP parser error.
#[derive(Debug, Clone, PartialEq)]
pub enum ParseError {
    /// Need more data to complete parsing.
    Incomplete,
    /// Invalid protocol data.
    Invalid(String),
}

/// RESP protocol parser (RESP2 + RESP3).
pub struct Parser;

/// Maximum nesting depth for aggregate types (arrays, maps).
///
/// Real RESP traffic nests only a level or two (a command is a flat array of
/// bulk strings). A deep chain of `*1\r\n` / `%1\r\n` headers is a malicious
/// frame trying to drive unbounded recursion and exhaust the stack, so we
/// reject anything past this generous ceiling.
const MAX_DEPTH: usize = 128;

/// Cap on how many elements are pre-reserved from an untrusted length header.
///
/// The `count > remaining/N` guards already reject headers that claim more
/// elements than the buffer could hold, but a frame can still nest many
/// aggregates whose declared counts each clear that bound, forcing a peak of
/// reserved-but-unused capacity that is quadratic in the input size. Reserving
/// at most this many slots up front — and letting the collection grow to fit
/// real data — keeps allocation proportional to the bytes actually present.
const MAX_PREALLOC: usize = 16;

impl Parser {
    /// Attempts to parse a RESP value from the buffer.
    ///
    /// Returns `Ok((value, consumed))` on success, where `consumed` is the
    /// number of bytes consumed from the buffer.
    ///
    /// Returns `Err(ParseError::Incomplete)` if more data is needed.
    pub fn parse(buf: &[u8]) -> Result<(RespValue, usize), ParseError> {
        Self::parse_depth(buf, 0)
    }

    /// Parses a single RESP value, tracking aggregate nesting `depth` to bound
    /// recursion. Top-level callers enter at depth 0; each nested array/map
    /// element is parsed one level deeper.
    fn parse_depth(buf: &[u8], depth: usize) -> Result<(RespValue, usize), ParseError> {
        if buf.is_empty() {
            return Err(ParseError::Incomplete);
        }

        match buf[0] {
            b'+' => Self::parse_simple_string(&buf[1..]).map(|(s, n)| (s, n + 1)),
            b'-' => Self::parse_error(&buf[1..]).map(|(s, n)| (s, n + 1)),
            b':' => Self::parse_integer(&buf[1..]).map(|(i, n)| (i, n + 1)),
            b'$' => Self::parse_bulk_string(&buf[1..]).map(|(s, n)| (s, n + 1)),
            b'*' => Self::parse_array(&buf[1..], depth).map(|(a, n)| (a, n + 1)),
            // RESP3 types
            b'_' => Self::parse_null(&buf[1..]).map(|(v, n)| (v, n + 1)),
            b'%' => Self::parse_map(&buf[1..], depth).map(|(m, n)| (m, n + 1)),
            b'=' => Self::parse_verbatim(&buf[1..]).map(|(v, n)| (v, n + 1)),
            c => Err(ParseError::Invalid(format!("unknown type byte: {c}"))),
        }
    }

    fn parse_line(buf: &[u8]) -> Result<(&[u8], usize), ParseError> {
        for i in 0..buf.len().saturating_sub(1) {
            if buf[i] == b'\r' && buf[i + 1] == b'\n' {
                return Ok((&buf[..i], i + 2));
            }
        }
        Err(ParseError::Incomplete)
    }

    fn parse_simple_string(buf: &[u8]) -> Result<(RespValue, usize), ParseError> {
        let (line, consumed) = Self::parse_line(buf)?;
        let s = String::from_utf8_lossy(line).into_owned();
        Ok((RespValue::SimpleString(s), consumed))
    }

    fn parse_error(buf: &[u8]) -> Result<(RespValue, usize), ParseError> {
        let (line, consumed) = Self::parse_line(buf)?;
        let s = String::from_utf8_lossy(line).into_owned();
        Ok((RespValue::Error(s), consumed))
    }

    fn parse_integer(buf: &[u8]) -> Result<(RespValue, usize), ParseError> {
        let (line, consumed) = Self::parse_line(buf)?;
        let s = std::str::from_utf8(line)
            .map_err(|_| ParseError::Invalid("invalid integer".to_string()))?;
        let i: i64 = s
            .parse()
            .map_err(|_| ParseError::Invalid("invalid integer".to_string()))?;
        Ok((RespValue::Integer(i), consumed))
    }

    fn parse_bulk_string(buf: &[u8]) -> Result<(RespValue, usize), ParseError> {
        let (line, line_consumed) = Self::parse_line(buf)?;
        let len_str = std::str::from_utf8(line)
            .map_err(|_| ParseError::Invalid("invalid bulk string length".to_string()))?;
        let len: i64 = len_str
            .parse()
            .map_err(|_| ParseError::Invalid("invalid bulk string length".to_string()))?;

        if len < 0 {
            return Ok((RespValue::BulkString(None), line_consumed));
        }

        let len = len as usize;
        let remaining = &buf[line_consumed..];

        if remaining.len() < len + 2 {
            return Err(ParseError::Incomplete);
        }

        let data = remaining[..len].to_vec();
        Ok((
            RespValue::BulkString(Some(data.into())),
            line_consumed + len + 2,
        ))
    }

    fn parse_array(buf: &[u8], depth: usize) -> Result<(RespValue, usize), ParseError> {
        let (line, line_consumed) = Self::parse_line(buf)?;
        let count_str = std::str::from_utf8(line)
            .map_err(|_| ParseError::Invalid("invalid array length".to_string()))?;
        let count: i64 = count_str
            .parse()
            .map_err(|_| ParseError::Invalid("invalid array length".to_string()))?;

        if count < 0 {
            return Ok((RespValue::Array(None), line_consumed));
        }

        if depth >= MAX_DEPTH {
            return Err(ParseError::Invalid("nesting too deep".to_string()));
        }

        let count = count as usize;
        let remaining = &buf[line_consumed..];

        // Each array element needs at least 3 bytes (e.g. `+\r\n`).
        // Reject early to avoid allocating based on an untrusted header.
        if count > remaining.len() / 3 {
            return Err(ParseError::Incomplete);
        }

        // Pre-reserve at most `MAX_PREALLOC`; the vec grows to fit real data.
        // Reserving the full untrusted `count` lets a nested frame amplify a
        // few KB into tens of MB of reserved-but-unused capacity (see the
        // `alloc_bound` regression test).
        let mut items = Vec::with_capacity(count.min(MAX_PREALLOC));
        let mut total_consumed = line_consumed;
        let mut remaining = remaining;

        for _ in 0..count {
            let (value, consumed) = Self::parse_depth(remaining, depth + 1)?;
            items.push(value);
            total_consumed += consumed;
            remaining = &remaining[consumed..];
        }

        Ok((RespValue::Array(Some(items)), total_consumed))
    }

    /// Parse RESP3 null: `_\r\n`.
    fn parse_null(buf: &[u8]) -> Result<(RespValue, usize), ParseError> {
        if buf.len() < 2 {
            return Err(ParseError::Incomplete);
        }
        if buf[0] == b'\r' && buf[1] == b'\n' {
            Ok((RespValue::Null, 2))
        } else {
            Err(ParseError::Invalid("expected \\r\\n after _".to_string()))
        }
    }

    /// Parse RESP3 verbatim string: `=<len>\r\n<format>:<data>\r\n`, where
    /// `format` is exactly three bytes and `len` counts `<format>:<data>`.
    fn parse_verbatim(buf: &[u8]) -> Result<(RespValue, usize), ParseError> {
        let (line, line_consumed) = Self::parse_line(buf)?;
        let len: usize = std::str::from_utf8(line)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| ParseError::Invalid("invalid verbatim string length".to_string()))?;
        if len < 4 {
            return Err(ParseError::Invalid(
                "verbatim string shorter than its format prefix".to_string(),
            ));
        }

        let remaining = &buf[line_consumed..];
        if remaining.len() < len.saturating_add(2) {
            return Err(ParseError::Incomplete);
        }
        if remaining[3] != b':' {
            return Err(ParseError::Invalid(
                "verbatim string format must be three bytes and a colon".to_string(),
            ));
        }
        if &remaining[len..len + 2] != b"\r\n" {
            return Err(ParseError::Invalid(
                "expected \\r\\n after verbatim string".to_string(),
            ));
        }

        let format = [remaining[0], remaining[1], remaining[2]];
        let data = remaining[4..len].to_vec();
        Ok((
            RespValue::Verbatim {
                format,
                data: data.into(),
            },
            line_consumed + len + 2,
        ))
    }

    /// Parse RESP3 map: `%<count>\r\n<key><value>...`.
    fn parse_map(buf: &[u8], depth: usize) -> Result<(RespValue, usize), ParseError> {
        let (line, line_consumed) = Self::parse_line(buf)?;
        let count_str = std::str::from_utf8(line)
            .map_err(|_| ParseError::Invalid("invalid map length".to_string()))?;
        let count: usize = count_str
            .parse()
            .map_err(|_| ParseError::Invalid("invalid map length".to_string()))?;

        if depth >= MAX_DEPTH {
            return Err(ParseError::Invalid("nesting too deep".to_string()));
        }

        let remaining = &buf[line_consumed..];

        // Each map entry (key + value) needs at least 6 bytes.
        if count > remaining.len() / 6 {
            return Err(ParseError::Incomplete);
        }

        // Pre-reserve at most `MAX_PREALLOC` entries; see `parse_array`.
        let mut entries = Vec::with_capacity(count.min(MAX_PREALLOC));
        let mut total_consumed = line_consumed;
        let mut remaining = remaining;

        for _ in 0..count {
            let (key, key_consumed) = Self::parse_depth(remaining, depth + 1)?;
            total_consumed += key_consumed;
            remaining = &remaining[key_consumed..];

            let (value, value_consumed) = Self::parse_depth(remaining, depth + 1)?;
            total_consumed += value_consumed;
            remaining = &remaining[value_consumed..];

            entries.push((key, value));
        }

        Ok((RespValue::Map(entries), total_consumed))
    }
}

/// Parses multiple commands from a buffer (for pipelining support).
pub fn parse_commands(buf: &mut BytesMut) -> Vec<RespValue> {
    parse_commands_limited(buf, usize::MAX)
}

/// Parses up to `limit` commands from the buffer.
///
/// Stops after `limit` complete commands have been parsed.  Unparsed data
/// (including partially received commands) stays in the buffer for the
/// next call.  The server does not call this; it bounds a pipeline batch in
/// its own loop over [`parse_command`](crate::parse_command).
pub fn parse_commands_limited(buf: &mut BytesMut, limit: usize) -> Vec<RespValue> {
    let mut commands = Vec::new();
    let mut offset = 0;

    while offset < buf.len() && commands.len() < limit {
        match Parser::parse(&buf[offset..]) {
            Ok((value, consumed)) => {
                commands.push(value);
                offset += consumed;
            }
            Err(ParseError::Incomplete | ParseError::Invalid(_)) => break,
        }
    }

    if offset > 0 {
        let _ = buf.split_to(offset);
    }

    commands
}

#[cfg(test)]
mod tests;
