//! RESP value types and serialization (RESP2 + RESP3).

use bytes::{BufMut, Bytes, BytesMut};

/// Protocol version negotiated on a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProtocolVersion {
    /// RESP2 (default for all connections).
    #[default]
    Resp2,
    /// RESP3, negotiated via the HELLO command.
    Resp3,
}

/// Response buffer that collects segments for vectored I/O (`writev`).
///
/// Small RESP framing data (headers, length prefixes, `\r\n` trailers) is
/// accumulated into an internal `BytesMut`. Large `Bytes` value payloads are
/// added as their own zero-copy segments (O(1) refcount bump). Small payloads
/// (≤ [`INLINE_PAYLOAD_THRESHOLD`] bytes) are copied into the framing buffer
/// instead, avoiding the overhead of an extra segment (`BytesMut::split`,
/// `Bytes` refcount, extra iovec in `writev`).
///
/// The result is a `Vec<Bytes>` suitable for `writev` where large value data
/// is never copied, and small values are coalesced to minimize segment count.
pub struct VectoredBuf {
    framing: BytesMut,
    segments: Vec<Bytes>,
    total_len: usize,
    protocol: ProtocolVersion,
}

impl Default for VectoredBuf {
    fn default() -> Self {
        Self::new()
    }
}

/// Payloads at or below this size are copied into the framing buffer instead
/// of being added as separate zero-copy segments. The copy is cheaper than the
/// per-segment overhead (BytesMut::split + freeze, Bytes refcount bump, extra
/// iovec in writev). 512 bytes covers the vast majority of cached values while
/// keeping the copy negligible.
const INLINE_PAYLOAD_THRESHOLD: usize = 512;

impl VectoredBuf {
    /// Create a new vectored response buffer.
    pub fn new() -> Self {
        Self {
            framing: BytesMut::with_capacity(4096),
            segments: Vec::new(),
            total_len: 0,
            protocol: ProtocolVersion::Resp2,
        }
    }

    /// Set the protocol version for this buffer.
    ///
    /// Controls how RESP3-only values are serialized: on RESP2, nulls become
    /// `$-1\r\n` / `*-1\r\n` and maps become flat arrays; on RESP3, nulls are
    /// `_\r\n` and maps are `%` frames.
    #[inline]
    pub fn set_protocol(&mut self, protocol: ProtocolVersion) {
        self.protocol = protocol;
    }

    /// Returns the protocol version configured for this buffer.
    #[inline]
    pub fn protocol(&self) -> ProtocolVersion {
        self.protocol
    }

    /// Write RESP framing bytes (headers, trailers, length prefixes).
    #[inline]
    pub fn put_framing(&mut self, data: &[u8]) {
        self.framing.put_slice(data);
        self.total_len += data.len();
    }

    /// Add a `Bytes` payload.
    ///
    /// Small payloads (≤ [`INLINE_PAYLOAD_THRESHOLD`]) are copied into the
    /// framing buffer to avoid segment overhead. Large payloads are added as
    /// a separate zero-copy segment (O(1) refcount bump).
    #[inline]
    pub fn put_payload(&mut self, data: Bytes) {
        if data.len() <= INLINE_PAYLOAD_THRESHOLD {
            self.framing.put_slice(&data);
            self.total_len += data.len();
        } else {
            if !self.framing.is_empty() {
                self.segments.push(self.framing.split().freeze());
            }
            self.total_len += data.len();
            self.segments.push(data);
        }
    }

    /// Total bytes across all segments (framing + payloads).
    pub fn len(&self) -> usize {
        self.total_len
    }

    /// True when no data has been written.
    pub fn is_empty(&self) -> bool {
        self.total_len == 0
    }

    /// Take all segments, resetting the buffer for reuse.
    pub fn take_segments(&mut self) -> Vec<Bytes> {
        if !self.framing.is_empty() {
            self.segments.push(self.framing.split().freeze());
        }
        self.total_len = 0;
        std::mem::take(&mut self.segments)
    }
}

/// RESP protocol value types (RESP2 + RESP3).
#[derive(Debug, Clone, PartialEq)]
pub enum RespValue {
    /// Simple string: +OK\r\n
    SimpleString(String),
    /// Error: -ERR message\r\n
    Error(String),
    /// Integer: :1000\r\n
    Integer(i64),
    /// Bulk string: $6\r\nfoobar\r\n (or $-1\r\n for null in RESP2)
    BulkString(Option<Bytes>),
    /// Array: *2\r\n... (or *-1\r\n for null in RESP2)
    Array(Option<Vec<RespValue>>),

    // -- RESP3 types --
    /// RESP3 null: _\r\n (`$-1\r\n` on a RESP2 connection)
    Null,
    /// RESP3 map: %<count>\r\n<key><value>... (a flat array of twice the
    /// count on a RESP2 connection)
    Map(Vec<(RespValue, RespValue)>),
    /// RESP3 verbatim string: =<len>\r\n<format>:<data>\r\n, where `format`
    /// is three bytes such as `txt` and `len` counts the format and colon (a
    /// plain bulk string of `data` on a RESP2 connection)
    Verbatim { format: [u8; 3], data: Bytes },
}

impl RespValue {
    /// Creates a simple "OK" response.
    pub fn ok() -> Self {
        RespValue::SimpleString("OK".to_string())
    }

    /// Creates a "PONG" response.
    pub fn pong() -> Self {
        RespValue::SimpleString("PONG".to_string())
    }

    /// Creates an error response.
    pub fn error(msg: impl Into<String>) -> Self {
        RespValue::Error(msg.into())
    }

    /// Creates a null bulk string.
    pub fn null() -> Self {
        RespValue::BulkString(None)
    }

    /// Creates a null array.
    pub fn null_array() -> Self {
        RespValue::Array(None)
    }

    /// Creates a bulk string from bytes.
    pub fn bulk(data: impl Into<Bytes>) -> Self {
        RespValue::BulkString(Some(data.into()))
    }

    /// Creates an array from values.
    pub fn array(values: Vec<RespValue>) -> Self {
        RespValue::Array(Some(values))
    }

    /// Creates a plain-text verbatim string, as Valkey's
    /// `addReplyVerbatim(..., "txt")` sends `INFO` and `CLUSTER INFO`.
    pub fn verbatim_txt(data: impl Into<Bytes>) -> Self {
        RespValue::Verbatim {
            format: *b"txt",
            data: data.into(),
        }
    }

    /// Serializes to RESP wire format into a [`VectoredBuf`].
    ///
    /// RESP framing (headers, length prefixes, trailers) is accumulated into
    /// the `VectoredBuf`'s internal BytesMut. BulkString value payloads are
    /// added as separate `Bytes` segments via O(1) refcount bump (or inlined
    /// for small values). The result is a `Vec<Bytes>` suitable for `writev`.
    ///
    /// The buffer's protocol decides how nulls, maps and verbatim strings are
    /// written, as Valkey's `addReplyNull`, `addReplyMapLen` and
    /// `addReplyVerbatim` do: on RESP3, every null is `_\r\n`, a map is a `%`
    /// frame and a verbatim string a `=` frame; on RESP2, `Null` is `$-1\r\n`,
    /// a map is a `*` array of its keys and values, twice the entry count, and
    /// a verbatim string is a bulk string of its data. Handlers can therefore
    /// build one reply for both protocols.
    pub fn serialize(&self, buf: &mut VectoredBuf) {
        let resp3 = buf.protocol == ProtocolVersion::Resp3;
        match self {
            RespValue::SimpleString(s) => {
                // Coalesce prefix + content + CRLF into one put_framing call
                // for short strings (the common case: "OK", "PONG"). Any
                // embedded `\r\n` in handler-built content is neutralized so it
                // cannot inject extra frames (see neutralize_crlf).
                let sb = s.as_bytes();
                if sb.len() <= 20 {
                    let mut tmp = [0u8; 24]; // '+' + 20 + '\r\n'
                    tmp[0] = b'+';
                    tmp[1..1 + sb.len()].copy_from_slice(sb);
                    let end = 1 + sb.len();
                    neutralize_crlf(&mut tmp[1..end]);
                    tmp[end] = b'\r';
                    tmp[end + 1] = b'\n';
                    buf.put_framing(&tmp[..end + 2]);
                } else {
                    buf.put_framing(b"+");
                    put_line_content(buf, sb);
                    buf.put_framing(b"\r\n");
                }
            }
            RespValue::Error(s) => {
                buf.put_framing(b"-");
                put_line_content(buf, s.as_bytes());
                buf.put_framing(b"\r\n");
            }
            RespValue::Integer(i) => {
                // Coalesce ':' + digits + CRLF into one put_framing call.
                let mut tmp = [0u8; 24]; // ':' + max 20 digits + '\r\n'
                tmp[0] = b':';
                let mut itoa_buf = itoa::Buffer::new();
                let digits = itoa_buf.format(*i).as_bytes();
                tmp[1..1 + digits.len()].copy_from_slice(digits);
                let end = 1 + digits.len();
                tmp[end] = b'\r';
                tmp[end + 1] = b'\n';
                buf.put_framing(&tmp[..end + 2]);
            }
            RespValue::BulkString(None) => {
                if resp3 {
                    buf.put_framing(b"_\r\n");
                } else {
                    buf.put_framing(b"$-1\r\n");
                }
            }
            RespValue::BulkString(Some(data)) => put_bulk(buf, data),
            RespValue::Verbatim { format, data } if resp3 => {
                // '=' + length (format, colon and data) + CRLF, then the
                // format prefix, all in one put_framing call.
                let mut tmp = [0u8; 28]; // '=' + max 20 digits + '\r\n' + "txt:"
                tmp[0] = b'=';
                let mut itoa_buf = itoa::Buffer::new();
                let digits = itoa_buf.format(data.len() + 4).as_bytes();
                tmp[1..1 + digits.len()].copy_from_slice(digits);
                let end = 1 + digits.len();
                tmp[end] = b'\r';
                tmp[end + 1] = b'\n';
                tmp[end + 2..end + 5].copy_from_slice(format);
                tmp[end + 5] = b':';
                buf.put_framing(&tmp[..end + 6]);
                buf.put_payload(data.clone());
                buf.put_framing(b"\r\n");
            }
            RespValue::Verbatim { data, .. } => put_bulk(buf, data),
            RespValue::Array(None) => {
                if resp3 {
                    buf.put_framing(b"_\r\n");
                } else {
                    buf.put_framing(b"*-1\r\n");
                }
            }
            RespValue::Array(Some(items)) => {
                // Coalesce '*' + count + CRLF into one put_framing call.
                let mut tmp = [0u8; 24];
                tmp[0] = b'*';
                let mut itoa_buf = itoa::Buffer::new();
                let digits = itoa_buf.format(items.len()).as_bytes();
                tmp[1..1 + digits.len()].copy_from_slice(digits);
                let end = 1 + digits.len();
                tmp[end] = b'\r';
                tmp[end + 1] = b'\n';
                buf.put_framing(&tmp[..end + 2]);
                for item in items {
                    item.serialize(buf);
                }
            }
            RespValue::Null => {
                if resp3 {
                    buf.put_framing(b"_\r\n");
                } else {
                    buf.put_framing(b"$-1\r\n");
                }
            }
            RespValue::Map(entries) => {
                // Coalesce the header + count + CRLF into one put_framing
                // call. RESP2 has no map type: it gets a flat array.
                let (prefix, count) = if resp3 {
                    (b'%', entries.len())
                } else {
                    (b'*', entries.len() * 2)
                };
                let mut tmp = [0u8; 24];
                tmp[0] = prefix;
                let mut itoa_buf = itoa::Buffer::new();
                let digits = itoa_buf.format(count).as_bytes();
                tmp[1..1 + digits.len()].copy_from_slice(digits);
                let end = 1 + digits.len();
                tmp[end] = b'\r';
                tmp[end + 1] = b'\n';
                buf.put_framing(&tmp[..end + 2]);
                for (key, value) in entries {
                    key.serialize(buf);
                    value.serialize(buf);
                }
            }
        }
    }

    /// Convenience: serialize to a flat `BytesMut` using RESP2 encoding.
    ///
    /// Intended for tests and benchmarks. Production code should use
    /// [`serialize`](Self::serialize) with a [`VectoredBuf`] for zero-copy I/O.
    pub fn serialize_flat(&self, buf: &mut BytesMut) {
        let mut vectored = VectoredBuf::new();
        self.serialize(&mut vectored);
        for segment in vectored.take_segments() {
            buf.put_slice(&segment);
        }
    }
}

/// Write a non-null bulk string: `$<len>\r\n<data>\r\n`.
///
/// This is the GET-hit reply, so keep it inlined into `serialize`.
#[inline]
fn put_bulk(buf: &mut VectoredBuf, data: &Bytes) {
    // Coalesce '$' + length + CRLF into one put_framing call.
    let mut tmp = [0u8; 24]; // '$' + max 20 digits + '\r\n'
    tmp[0] = b'$';
    let mut itoa_buf = itoa::Buffer::new();
    let digits = itoa_buf.format(data.len()).as_bytes();
    tmp[1..1 + digits.len()].copy_from_slice(digits);
    let end = 1 + digits.len();
    tmp[end] = b'\r';
    tmp[end + 1] = b'\n';
    buf.put_framing(&tmp[..end + 2]);
    buf.put_payload(data.clone());
    buf.put_framing(b"\r\n");
}

/// Write the body of a line-based reply (`+` simple string / `-` error),
/// neutralizing any embedded `\r\n`.
///
/// These two RESP types are newline-delimited: their content runs to the next
/// `\r\n` and the wire format has no escaping. A value built by a command
/// handler (not the parser — the parser stops a line at the first `\r\n`, so it
/// can never produce a body containing one) can carry a raw `\r\n`, which would
/// split the reply into extra frames on the client — response splitting / frame
/// injection. We neutralize each embedded `\r\n` (see [`neutralize_crlf`]).
///
/// Only the two-byte `\r\n` *sequence* is neutralized, not a lone `\r` or `\n`:
/// a bare control byte is not a RESP frame delimiter (so it cannot inject), and
/// leaving it untouched keeps serialization a faithful inverse of the parser,
/// which accepts lone control bytes in a line body (the `resp_roundtrip` /
/// `resp3_roundtrip` differential oracles rely on that identity).
///
/// Length-prefixed types (bulk strings) are deliberately *not* routed through
/// here: their content is framed by an explicit byte count, so a raw `\r\n` is
/// unambiguous and is written verbatim.
///
/// The scan is allocation-free for the overwhelmingly common case of clean
/// content; the copy runs only when a `\r\n` is actually present.
fn put_line_content(buf: &mut VectoredBuf, content: &[u8]) {
    if content.windows(2).any(|w| w == b"\r\n") {
        let mut sanitized = content.to_vec();
        neutralize_crlf(&mut sanitized);
        buf.put_framing(&sanitized);
    } else {
        buf.put_framing(content);
    }
}

/// Overwrite every embedded `\r\n` pair in `body` with two spaces, in place.
///
/// This removes the only byte sequence a RESP-compliant client treats as a
/// line/frame terminator, so a `+`/`-` reply body cannot inject an extra frame.
/// Replacement is length-preserving (two bytes → two bytes), keeping
/// `VectoredBuf` length accounting exact. Spaces can never combine with adjacent
/// bytes to form a new `\r\n`, so a single left-to-right pass suffices.
fn neutralize_crlf(body: &mut [u8]) {
    let mut i = 0;
    while i + 1 < body.len() {
        if body[i] == b'\r' && body[i + 1] == b'\n' {
            body[i] = b' ';
            body[i + 1] = b' ';
            i += 2;
        } else {
            i += 1;
        }
    }
}

#[cfg(test)]
mod tests;
