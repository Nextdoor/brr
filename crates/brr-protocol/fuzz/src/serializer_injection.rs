//! Fuzz target for RESP serializer frame/response injection.
//!
//! Unlike `resp_roundtrip` / `resp3_roundtrip`, which seed values by *parsing*
//! wire bytes, this target builds an `arbitrary`-derived [`RespValue`]
//! **directly** — the way a command handler does — and then serializes it. That
//! distinction is the whole point: the parser stops a line at the first `\r\n`,
//! so it can never construct a `SimpleString`/`Error` whose content embeds a
//! CRLF. A command handler can, and the serializer writes that content
//! unescaped. Such a value frame-injects: the serialized bytes decode to more
//! than one frame (response splitting).
//!
//! Oracle: serialize the value under both RESP2 and RESP3 and assert the bytes
//! re-parse to exactly one value that consumes the whole buffer. Anything left
//! over means an extra/injected frame — a real security bug. The fix is to
//! escape or reject CRLF when serializing handler-built simple strings/errors.

use arbitrary::{Arbitrary, Result, Unstructured};
use brr_protocol::{Parser, ProtocolVersion, RespValue, VectoredBuf};
use bytes::Bytes;

/// Deepest aggregate nesting the generator emits. `serialize` and
/// `Parser::parse` are both recursive, so this bounds their recursion (and the
/// generator's own) to keep a legitimately-generated value from overflowing the
/// stack. It also leaves ample headroom under the depth ceiling the RESP
/// parser-hardening work introduces (`MAX_DEPTH` = 128): at 16 a generated value
/// never trips a "nesting too deep" rejection on re-parse, which would be a
/// spurious panic rather than an injection.
const MAX_GEN_DEPTH: usize = 16;

/// Upper bound on element/entry counts for generated aggregates. Total node
/// count is already bounded by the input length (each node consumes at least the
/// variant selector byte); this just keeps any single level shallow-and-wide.
const MAX_ELEMENTS: usize = 8;

/// A [`RespValue`] generated directly from fuzzer bytes rather than by parsing a
/// wire frame — the surface the round-trip targets structurally cannot reach.
#[derive(Debug)]
pub struct ArbRespValue(RespValue);

impl<'a> Arbitrary<'a> for ArbRespValue {
    fn arbitrary(u: &mut Unstructured<'a>) -> Result<Self> {
        Ok(ArbRespValue(gen_value(u, 0)?))
    }
}

/// The selector byte that picks [`RespValue::Verbatim`]. Every other byte
/// picks `byte % 8` (`byte % 6` past [`MAX_GEN_DEPTH`]), which is how the
/// generator read its selector before `Verbatim` existed, so the committed
/// regression seeds still decode to the values they were found as. The
/// `fuzz_seed_replay` test
/// `serializer_injection_pre_verbatim_seeds_decode_as_before` checks that none
/// of those seeds uses this byte.
const VERBATIM_SELECTOR: u8 = 0xFD;

/// Build one `RespValue`, tracking `depth` so nesting stays under the parser's
/// ceiling. Leaf variants (indices 0..=5, and `Verbatim`) carry the
/// injection-relevant content; aggregates (6, 7) recurse. Past
/// [`MAX_GEN_DEPTH`] only leaves are emitted.
fn gen_value(u: &mut Unstructured, depth: usize) -> Result<RespValue> {
    // One byte, as `int_in_range(0..=7)` read it, so old seeds keep their shape.
    let selector = u8::arbitrary(u)?;
    if selector == VERBATIM_SELECTOR {
        return Ok(RespValue::Verbatim {
            format: <[u8; 3]>::arbitrary(u)?,
            data: Bytes::from(Vec::<u8>::arbitrary(u)?),
        });
    }
    let variants: u8 = if depth >= MAX_GEN_DEPTH { 6 } else { 8 };
    Ok(match selector % variants {
        0 => RespValue::SimpleString(String::arbitrary(u)?),
        1 => RespValue::Error(String::arbitrary(u)?),
        2 => RespValue::Integer(i64::arbitrary(u)?),
        3 => RespValue::BulkString(None),
        4 => RespValue::BulkString(Some(Bytes::from(Vec::<u8>::arbitrary(u)?))),
        5 => RespValue::Null,
        6 => {
            // Array: null a fraction of the time, else 0..=MAX_ELEMENTS items.
            if u.ratio(1u8, 4u8)? {
                RespValue::Array(None)
            } else {
                let n = u.int_in_range(0..=MAX_ELEMENTS)?;
                let mut items = Vec::with_capacity(n);
                for _ in 0..n {
                    items.push(gen_value(u, depth + 1)?);
                }
                RespValue::Array(Some(items))
            }
        }
        _ => {
            // Map: 0..=MAX_ELEMENTS key/value entries.
            let n = u.int_in_range(0..=MAX_ELEMENTS)?;
            let mut entries = Vec::with_capacity(n);
            for _ in 0..n {
                let key = gen_value(u, depth + 1)?;
                let value = gen_value(u, depth + 1)?;
                entries.push((key, value));
            }
            RespValue::Map(entries)
        }
    })
}

/// Serialize `value` to a flat byte buffer under the given protocol version.
fn serialize_with(value: &RespValue, protocol: ProtocolVersion) -> Vec<u8> {
    let mut buf = VectoredBuf::new();
    buf.set_protocol(protocol);
    value.serialize(&mut buf);
    let mut out = Vec::new();
    for seg in buf.take_segments() {
        out.extend_from_slice(&seg);
    }
    out
}

/// Assert the serialized form of `value` re-parses to exactly one frame that
/// consumes the entire buffer. A short read means the serializer emitted a value
/// whose content split into extra frames — frame/response injection.
///
/// This is a framing oracle only: it deliberately does not compare the re-parsed
/// value to the original. Serializing a `SimpleString`/`Error` neutralizes every
/// embedded CRLF (so the content is intentionally not preserved), and value
/// equality for parser-derived values is already covered by `resp_roundtrip` /
/// `resp3_roundtrip`.
fn assert_single_frame(value: &RespValue, protocol: ProtocolVersion) {
    let bytes = serialize_with(value, protocol);

    let (_reparsed, consumed) = match Parser::parse(&bytes) {
        Ok(v) => v,
        Err(e) => panic!(
            "{protocol:?}: serialized value failed to re-parse ({e:?}); a well-formed \
             serialized frame must always parse\nvalue={value:?}\nbytes={bytes:?}"
        ),
    };

    assert_eq!(
        consumed,
        bytes.len(),
        "{protocol:?}: serialized value re-parsed as a frame leaving {} of {} bytes unconsumed — \
         a handler-built SimpleString/Error with an embedded CRLF frame-injects here (response \
         splitting).\nvalue={value:?}\nbytes={bytes:?}",
        bytes.len() - consumed,
        bytes.len(),
    );
}

pub fn run(input: ArbRespValue) {
    let value = input.0;
    assert_single_frame(&value, ProtocolVersion::Resp2);
    assert_single_frame(&value, ProtocolVersion::Resp3);
}

/// True when `value` is or contains a [`RespValue::Verbatim`].
pub fn contains_verbatim(value: &RespValue) -> bool {
    match value {
        RespValue::Verbatim { .. } => true,
        RespValue::Array(Some(items)) => items.iter().any(contains_verbatim),
        RespValue::Map(entries) => entries
            .iter()
            .any(|(k, v)| contains_verbatim(k) || contains_verbatim(v)),
        _ => false,
    }
}

/// Decode raw bytes into the value the harness would serialize, as libFuzzer
/// decodes them; `None` when the bytes do not decode.
pub fn decode(data: &[u8]) -> Option<RespValue> {
    <ArbRespValue as Arbitrary>::arbitrary_take_rest(Unstructured::new(data))
        .ok()
        .map(|input| input.0)
}

/// Decode raw bytes the way libFuzzer does and run the harness;
/// bytes that do not decode are skipped, as libFuzzer skips them.
pub fn run_bytes(data: &[u8]) {
    if let Ok(input) = <ArbRespValue as Arbitrary>::arbitrary_take_rest(Unstructured::new(data)) {
        run(input);
    }
}
