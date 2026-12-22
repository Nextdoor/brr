//! A RESP2/RESP3 reply reader and structural differ for the Valkey golden
//! tests.
//!
//! This is deliberately independent of `brr_protocol`: the golden tests check
//! brr's bytes against Valkey's, so they must not read either side through
//! brr's own parser, which could hide a difference (for example by reading
//! `_` and `$-1` as the same value). Every frame keeps its type byte and its
//! exact payload bytes, and the reader rejects anything the RESP3
//! specification does not allow (and attributes and streamed types, which
//! Valkey does not send), so a malformed reply from brr fails the test
//! instead of comparing equal to a well-formed one.

use std::fmt;

/// One RESP reply frame, keeping the type byte it was sent with. Ordered
/// by type byte and then raw bytes, so frames can be compared as sorted sets.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Frame {
    /// A single-line frame: `+` simple string, `-` error, `:` integer,
    /// `_` null, `,` double, `#` boolean, `(` big number.
    Line(u8, Vec<u8>),
    /// A length-prefixed frame: `$` bulk string, `=` verbatim string, `!` bulk
    /// error. `None` is the RESP2 null (`$-1`).
    Blob(u8, Option<Vec<u8>>),
    /// An aggregate: `*` array, `%` map (keys and values interleaved), `~` set,
    /// `>` push. `None` is the RESP2 null array (`*-1`).
    Agg(u8, Option<Vec<Frame>>),
}

impl Frame {
    pub(super) fn kind(&self) -> u8 {
        match self {
            Frame::Line(kind, _) | Frame::Blob(kind, _) | Frame::Agg(kind, _) => *kind,
        }
    }

    /// The text of a bulk, verbatim or simple string, if this is one.
    pub(super) fn text(&self) -> Option<&str> {
        match self {
            Frame::Blob(b'$' | b'=', Some(data)) | Frame::Line(b'+', data) => {
                std::str::from_utf8(data).ok()
            }
            _ => None,
        }
    }

    /// Whether `needle` occurs in the payload of this frame or any frame
    /// within it.
    pub(super) fn contains(&self, needle: &[u8]) -> bool {
        let found = |data: &[u8]| data.windows(needle.len()).any(|w| w == needle);
        match self {
            Frame::Line(_, data) | Frame::Blob(_, Some(data)) => found(data),
            Frame::Blob(_, None) | Frame::Agg(_, None) => false,
            Frame::Agg(_, Some(items)) => items.iter().any(|item| item.contains(needle)),
        }
    }

    /// The payload of a `txt` verbatim string or a bulk string: the text that
    /// RESP3 sends as `=<len>\r\ntxt:<text>` and RESP2 as a bulk string.
    pub(super) fn text_payload(&self) -> Option<&str> {
        match self {
            Frame::Blob(b'=', Some(data)) => std::str::from_utf8(data.strip_prefix(b"txt:")?).ok(),
            Frame::Blob(b'$', Some(data)) => std::str::from_utf8(data).ok(),
            _ => None,
        }
    }

    /// The key names of a map-shaped reply: a RESP3 map, or a RESP2 array
    /// that carries one flattened (even length, every key a short identifier
    /// such as `id` or `replication-offset`). An array of identifier-like
    /// values (two MGET values such as `value1`, `value2`) can be read as a
    /// map too; that only changes how a difference is reported (`.value1`
    /// rather than `[1]`), since every key and value is still compared.
    pub(super) fn entry_names(&self) -> Option<Vec<&str>> {
        let Frame::Agg(kind @ (b'%' | b'*'), Some(items)) = self else {
            return None;
        };
        if items.len() % 2 != 0 || (*kind == b'*' && items.is_empty()) {
            return None;
        }
        items
            .chunks(2)
            .map(|pair| {
                let key = pair[0].text()?;
                (*kind == b'%' || is_identifier(key)).then_some(key)
            })
            .collect()
    }
}

fn is_identifier(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 32
        && key
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

impl fmt::Display for Frame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = char::from(self.kind());
        match self {
            Frame::Line(_, data) => write!(f, "{kind}{}", String::from_utf8_lossy(data)),
            Frame::Blob(_, None) => write!(f, "{kind}-1"),
            Frame::Blob(_, Some(data)) => write!(f, "{kind}{:?}", String::from_utf8_lossy(data)),
            Frame::Agg(_, None) => write!(f, "{kind}-1"),
            Frame::Agg(_, Some(items)) => {
                let count = if kind == '%' {
                    items.len() / 2
                } else {
                    items.len()
                };
                write!(f, "{kind}{count}[")?;
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{item}")?;
                }
                f.write_str("]")
            }
        }
    }
}

/// Why [`parse`] could not read a frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ParseError {
    /// The data ends inside a frame; more bytes could complete it.
    Incomplete,
    /// The data breaks the RESP grammar; no more bytes can fix it.
    Invalid(String),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Incomplete => f.write_str("reply ends inside a frame"),
            ParseError::Invalid(why) => f.write_str(why),
        }
    }
}

/// Deeper nesting than any Valkey reply has; a guard against runaway
/// recursion on corrupt input.
const MAX_DEPTH: usize = 32;

/// Split a reply stream into its top-level frames.
pub(super) fn parse_all(mut data: &[u8]) -> Result<Vec<Frame>, String> {
    let mut frames = Vec::new();
    while !data.is_empty() {
        let (frame, used) = parse(data).map_err(|err| err.to_string())?;
        frames.push(frame);
        data = &data[used..];
    }
    Ok(frames)
}

/// Parse the first frame of `data`, returning it and the bytes it used.
pub(super) fn parse(data: &[u8]) -> Result<(Frame, usize), ParseError> {
    parse_at_depth(data, 0)
}

fn invalid<T>(why: String) -> Result<T, ParseError> {
    Err(ParseError::Invalid(why))
}

fn parse_at_depth(data: &[u8], depth: usize) -> Result<(Frame, usize), ParseError> {
    if depth > MAX_DEPTH {
        return invalid(format!("nested deeper than {MAX_DEPTH} levels"));
    }
    let Some(&kind) = data.first() else {
        return Err(ParseError::Incomplete);
    };
    let Some(line_end) = data.windows(2).position(|w| w == b"\r\n") else {
        // With no CRLF anywhere, any LF is bare, and so is any CR that is not
        // the last byte; only a final CR may still become a line end.
        let last = data.len() - 1;
        let bare = data
            .iter()
            .enumerate()
            .any(|(i, &b)| b == b'\n' || (b == b'\r' && i != last));
        if bare {
            return invalid(format!(
                "bare CR or LF in {:?}",
                String::from_utf8_lossy(data)
            ));
        }
        return Err(ParseError::Incomplete);
    };
    if line_end == 0 {
        return invalid("a line with no type byte".to_string());
    }
    let line = &data[1..line_end];
    let after_line = line_end + 2;
    let what = || format!("{}{}", char::from(kind), String::from_utf8_lossy(line));
    if line.iter().any(|&b| b == b'\r' || b == b'\n') {
        return invalid(format!("bare CR or LF in {:?}", what()));
    }
    let frame_line = || Ok((Frame::Line(kind, line.to_vec()), after_line));
    match kind {
        b'+' | b'-' => frame_line(),
        b':' => {
            if is_integer(line) && std::str::from_utf8(line).is_ok_and(|s| s.parse::<i64>().is_ok())
            {
                frame_line()
            } else {
                invalid(format!("invalid integer {:?}", what()))
            }
        }
        b'(' if is_integer(line) => frame_line(),
        b',' if is_double(line) => frame_line(),
        b'#' if line == b"t" || line == b"f" => frame_line(),
        b'_' if line.is_empty() => frame_line(),
        b'(' | b',' | b'#' | b'_' => invalid(format!("invalid {:?}", what())),
        b'$' | b'=' | b'!' => {
            // `$-1` is RESP2's null bulk string; no other negative length is
            // legal for any blob type.
            if kind == b'$' && line == b"-1" {
                return Ok((Frame::Blob(kind, None), after_line));
            }
            let len = length(line)
                .ok_or_else(|| ParseError::Invalid(format!("bad length {:?}", what())))?;
            let end = after_line
                .checked_add(len)
                .ok_or_else(|| ParseError::Invalid(format!("length overflows {:?}", what())))?;
            let terminator_end = end
                .checked_add(2)
                .ok_or_else(|| ParseError::Invalid(format!("length overflows {:?}", what())))?;
            let Some(terminator) = data.get(end..terminator_end) else {
                return Err(ParseError::Incomplete);
            };
            if terminator != b"\r\n" {
                return invalid(format!(
                    "{} payload of {len} bytes not followed by CRLF",
                    what()
                ));
            }
            let payload = &data[after_line..end];
            // A verbatim string is `<3-byte format>:<text>`.
            if kind == b'=' && (payload.len() < 4 || payload[3] != b':') {
                return invalid(format!(
                    "verbatim string without a format: {:?}",
                    String::from_utf8_lossy(payload)
                ));
            }
            Ok((Frame::Blob(kind, Some(payload.to_vec())), end + 2))
        }
        b'*' | b'%' | b'~' | b'>' => {
            // `*-1` is RESP2's null array; no other negative length is legal
            // for any aggregate type.
            if kind == b'*' && line == b"-1" {
                return Ok((Frame::Agg(kind, None), after_line));
            }
            let len = length(line)
                .ok_or_else(|| ParseError::Invalid(format!("bad length {:?}", what())))?;
            let count = if kind == b'%' {
                len.checked_mul(2)
            } else {
                Some(len)
            }
            .ok_or_else(|| ParseError::Invalid(format!("length overflows {:?}", what())))?;
            // No preallocation: the count is untrusted.
            let mut items = Vec::new();
            let mut pos = after_line;
            for _ in 0..count {
                let (item, used) = parse_at_depth(&data[pos..], depth + 1)?;
                items.push(item);
                pos += used;
            }
            Ok((Frame::Agg(kind, Some(items)), pos))
        }
        other => invalid(format!("unsupported frame type {:?}", char::from(other))),
    }
}

/// A length as RESP writes it: decimal digits, no sign, no leading zero.
fn length(line: &[u8]) -> Option<usize> {
    let canonical = !line.is_empty()
        && line.iter().all(u8::is_ascii_digit)
        && (line == b"0" || line[0] != b'0');
    canonical.then(|| std::str::from_utf8(line).ok()?.parse().ok())?
}

/// `[+|-]<digits>`, as RESP3 allows for integers and big numbers.
fn is_integer(line: &[u8]) -> bool {
    let digits = line
        .strip_prefix(b"-")
        .or_else(|| line.strip_prefix(b"+"))
        .unwrap_or(line);
    !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
}

/// A RESP3 double: `[+|-]<digits>[.<digits>][(e|E)[+|-]<digits>]`, `inf`,
/// `-inf` or `nan`.
fn is_double(line: &[u8]) -> bool {
    if matches!(line, b"inf" | b"-inf" | b"nan") {
        return true;
    }
    let unsigned = line
        .strip_prefix(b"-")
        .or_else(|| line.strip_prefix(b"+"))
        .unwrap_or(line);
    let (mantissa, exponent) = match unsigned.iter().position(|&b| b == b'e' || b == b'E') {
        Some(at) => (&unsigned[..at], Some(&unsigned[at + 1..])),
        None => (unsigned, None),
    };
    let digits = |part: &[u8]| !part.is_empty() && part.iter().all(u8::is_ascii_digit);
    let mantissa_ok = match mantissa.iter().position(|&b| b == b'.') {
        Some(at) => digits(&mantissa[..at]) && digits(&mantissa[at + 1..]),
        None => digits(mantissa),
    };
    mantissa_ok && exponent.is_none_or(is_integer)
}

/// What a masked reply value must be before it is replaced.
#[derive(Debug, Clone)]
pub(super) enum Expect {
    /// Exactly this text (a node ID, address, port or version).
    Exact(String),
    /// A positive integer frame (a client ID).
    PositiveInteger,
}

/// Replace one value that legitimately differs between any two servers with
/// a placeholder, at reply paths matching `path` ([`glob_path`]), and only
/// when the value there is what `expect` says. A value of the wrong shape, or
/// a server's own value at a path where it does not belong, is left as it is
/// and shows up as a difference.
#[derive(Debug, Clone)]
pub(super) struct Mask {
    pub path: &'static str,
    pub expect: Expect,
    pub placeholder: &'static str,
}

/// Apply `masks` to `frame`, whose path within the reply is `path`.
pub(super) fn mask(frame: &mut Frame, path: &str, masks: &[Mask]) {
    for m in masks {
        if glob_path(m.path, path) && m.matches(frame) {
            if let Frame::Line(_, data) | Frame::Blob(_, Some(data)) = frame {
                *data = m.placeholder.as_bytes().to_vec();
            }
            return;
        }
    }
    let names: Option<Vec<String>> = frame
        .entry_names()
        .map(|names| names.into_iter().map(str::to_string).collect());
    let Frame::Agg(_, Some(items)) = frame else {
        return;
    };
    match names {
        Some(names) => {
            for (name, value) in names.iter().zip(items.iter_mut().skip(1).step_by(2)) {
                mask(value, &format!("{path}.{name}"), masks);
            }
        }
        None => {
            for (i, item) in items.iter_mut().enumerate() {
                mask(item, &format!("{path}[{i}]"), masks);
            }
        }
    }
}

impl Mask {
    fn matches(&self, frame: &Frame) -> bool {
        match (&self.expect, frame) {
            (Expect::Exact(value), Frame::Line(_, data) | Frame::Blob(_, Some(data))) => {
                value.as_bytes() == data.as_slice()
            }
            (Expect::PositiveInteger, Frame::Line(b':', data)) => std::str::from_utf8(data)
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .is_some_and(|id| id > 0 && !data.starts_with(b"+")),
            _ => false,
        }
    }
}

/// What kind of difference a [`Diff`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DiffKind {
    /// The two servers sent different frame types (`%` vs `*`, `_` vs `$-1`).
    Type,
    /// A map-shaped reply has different keys, or the same keys in another order.
    Keys,
    /// An array has a different number of elements.
    Length,
    /// Same type, different value. For an error reply: same error code,
    /// different message.
    Value,
    /// Error replies with different error codes (`ERR` vs `NOPROTO`).
    Code,
    /// Valkey sends a field of an INFO-style reply (INFO, CLUSTER INFO) that brr omits.
    Missing,
    /// The text of an INFO-style or CLUSTER NODES reply breaks Valkey's line layout.
    Layout,
    /// The servers sent a different number of replies to a script.
    Count,
    /// A reply, before masking, already contains a mask placeholder, which
    /// would compare equal to a masked value.
    Placeholder,
}

/// One difference between Valkey's reply and brr's, at `path` within the
/// reply (`[0].nodes[1].health`; RESP2 flattened maps use the same key paths
/// as RESP3 maps).
#[derive(Debug, Clone)]
pub(super) struct Diff {
    pub path: String,
    pub kind: DiffKind,
    pub valkey: String,
    pub brr: String,
}

/// The error code of an error reply: its first word (`ERR`, `NOPROTO`,
/// `MOVED`, ...), which clients match on.
fn error_code(error: &[u8]) -> &[u8] {
    error.split(|&b| b == b' ').next().unwrap_or_default()
}

/// Compare `valkey` and `brr` frame by frame, appending every difference.
pub(super) fn diff(valkey: &Frame, brr: &Frame, path: &str, out: &mut Vec<Diff>) {
    if valkey.kind() != brr.kind() {
        out.push(Diff {
            path: path.to_string(),
            kind: DiffKind::Type,
            valkey: valkey.to_string(),
            brr: brr.to_string(),
        });
        return;
    }
    if let (
        Some(valkey_names),
        Some(brr_names),
        Frame::Agg(_, Some(valkey_items)),
        Frame::Agg(_, Some(brr_items)),
    ) = (valkey.entry_names(), brr.entry_names(), valkey, brr)
    {
        diff_entries(
            &valkey_names,
            valkey_items,
            &brr_names,
            brr_items,
            path,
            out,
        );
        return;
    }
    match (valkey, brr) {
        (Frame::Agg(_, Some(valkey_items)), Frame::Agg(_, Some(brr_items))) => {
            if valkey_items.len() != brr_items.len() {
                out.push(Diff {
                    path: path.to_string(),
                    kind: DiffKind::Length,
                    valkey: format!("{} elements: {valkey}", valkey_items.len()),
                    brr: format!("{} elements: {brr}", brr_items.len()),
                });
            }
            for (i, (v, b)) in valkey_items.iter().zip(brr_items).enumerate() {
                diff(v, b, &format!("{path}[{i}]"), out);
            }
        }
        (Frame::Line(b'-', valkey_error), Frame::Line(b'-', brr_error))
            if error_code(valkey_error) != error_code(brr_error) =>
        {
            out.push(Diff {
                path: path.to_string(),
                kind: DiffKind::Code,
                valkey: valkey.to_string(),
                brr: brr.to_string(),
            });
        }
        _ if valkey != brr => out.push(Diff {
            path: path.to_string(),
            kind: DiffKind::Value,
            valkey: valkey.to_string(),
            brr: brr.to_string(),
        }),
        _ => {}
    }
}

/// Map-shaped replies. The key lists must be equal, in order; then each key
/// frame (its type: a bulk-string and a simple-string key with the same text
/// differ) and each value are compared in place. When the key lists differ,
/// that is reported once, and each key is matched to the same occurrence of
/// that key on the other side, so the values that both sides send are still
/// compared.
fn diff_entries(
    valkey_names: &[&str],
    valkey_items: &[Frame],
    brr_names: &[&str],
    brr_items: &[Frame],
    path: &str,
    out: &mut Vec<Diff>,
) {
    if valkey_names != brr_names {
        // Each side's entries the other lacks, key and value as sent, so an
        // excused key difference still pins what the extra entries hold.
        let unmatched = |names: &[&str], items: &[Frame], other: &[&str]| -> String {
            let extras: Vec<String> = names
                .iter()
                .enumerate()
                .filter(|&(i, name)| {
                    let occurrence = names[..i].iter().filter(|n| *n == name).count();
                    other.iter().filter(|n| *n == name).count() <= occurrence
                })
                .map(|(i, _)| format!("{} {}", items[2 * i], items[2 * i + 1]))
                .collect();
            if extras.is_empty() {
                format!("{names:?}")
            } else {
                format!("{names:?} with {}", extras.join(", "))
            }
        };
        out.push(Diff {
            path: path.to_string(),
            kind: DiffKind::Keys,
            valkey: unmatched(valkey_names, valkey_items, brr_names),
            brr: unmatched(brr_names, brr_items, valkey_names),
        });
    }
    for (i, name) in valkey_names.iter().enumerate() {
        let occurrence = valkey_names[..i].iter().filter(|n| *n == name).count();
        let Some(j) = brr_names
            .iter()
            .enumerate()
            .filter(|(_, n)| *n == name)
            .nth(occurrence)
            .map(|(j, _)| j)
        else {
            continue;
        };
        let child = format!("{path}.{name}");
        let (valkey_key, brr_key) = (&valkey_items[2 * i], &brr_items[2 * j]);
        if valkey_key.kind() != brr_key.kind() {
            out.push(Diff {
                path: format!("{child}[key]"),
                kind: DiffKind::Type,
                valkey: valkey_key.to_string(),
                brr: brr_key.to_string(),
            });
        }
        diff(&valkey_items[2 * i + 1], &brr_items[2 * j + 1], &child, out);
    }
}

/// `*` in `pattern` matches any run of characters; everything else matches
/// itself. For versions, commands and reply values.
pub(super) fn glob(pattern: &str, text: &str) -> bool {
    glob_until(pattern, text, &[])
}

/// [`glob`] for reply paths: `*` stops at a path separator (`.`, `[`, `]`),
/// so `[*]` matches `[0]` but not `[0].nodes[1]`, and `Server.*` matches one
/// field of the Server section.
pub(super) fn glob_path(pattern: &str, path: &str) -> bool {
    glob_until(pattern, path, &['.', '[', ']'])
}

fn glob_until(pattern: &str, text: &str, separators: &[char]) -> bool {
    match pattern.split_once('*') {
        None => pattern == text,
        Some((prefix, rest)) => {
            let Some(text) = text.strip_prefix(prefix) else {
                return false;
            };
            let run = text.find(separators).unwrap_or(text.len());
            (0..=run).any(|i| text.is_char_boundary(i) && glob_until(rest, &text[i..], separators))
        }
    }
}
