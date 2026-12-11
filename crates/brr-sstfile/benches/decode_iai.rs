//! Instruction-count benchmark (iai-callgrind) for block decompression.
//!
//! Isolates the per-call **allocation tax** of the two decode entry points —
//! a difference in buffer strategy, not in codec:
//!
//!   * [`DecompressContext::decompress`] returns an owned `Vec`, so it heap-
//!     allocates the decompressed block on every call (and for `None` copies
//!     the input with `to_vec`);
//!   * [`DecompressContext::decompress_into_buf`] decodes into a reused scratch
//!     buffer, so in steady state it neither allocates nor re-zero-fills, and
//!     for `None` it returns the input slice with no copy at all.
//!
//! Each codec is run through both paths; the *owned − reused* delta is the
//! allocation/copy cost the warm-GET path avoids by routing through
//! `decompress_into_buf` (productionized in the borrowed-read PR). The LZ4
//! library underneath does identical decode work in either path, so this delta
//! is independent of the decoder choice — it measures the buffer strategy. The
//! scratch is pre-warmed in setup so the measured call is steady-state.

use brr_sstfile::{CompressionType, DecompressContext, PreparedDict};
use iai_callgrind::{
    library_benchmark, library_benchmark_group, main, Callgrind, EventKind, LibraryBenchmarkConfig,
};
use std::hint::black_box;

/// Uncompressed block size to decode (~one SST data block).
const BLOCK_LEN: usize = 4096;

/// Semi-repetitive payload that compresses like real SST block data.
fn sample_block() -> Vec<u8> {
    let mut v = Vec::with_capacity(BLOCK_LEN + 64);
    let mut i = 0u32;
    while v.len() < BLOCK_LEN {
        v.extend_from_slice(format!("user:{i:08}\x01value:{i:08}:payload-field-aaaa\n").as_bytes());
        i += 1;
    }
    v.truncate(BLOCK_LEN);
    v
}

/// Representative dictionary content (repeated tokens, like a trained dict).
fn sample_dict() -> Vec<u8> {
    b"user:value:payload-field-aaaa\x01\n".repeat(48)
}

/// LE base-128 varint (RocksDB block size prefix).
fn put_varint32(mut v: u32, out: &mut Vec<u8>) {
    loop {
        let mut byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if v == 0 {
            break;
        }
    }
}

/// RocksDB LZ4 block layout: varint32 decompressed-size prefix + lz4 body.
fn lz4_dict_block(data: &[u8], dict: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    put_varint32(data.len() as u32, &mut out);
    out.extend_from_slice(&lz4_flex::block::compress_with_dict(data, dict));
    out
}

type DictCase = (DecompressContext, Vec<u8>, PreparedDict);
type PlainCase = (DecompressContext, Vec<u8>);

/// LZ4+dict block, scratch and codec context pre-warmed so the measured call is
/// steady-state — no first-touch allocation or zero-fill.
fn setup_lz4_dict() -> DictCase {
    let dict = sample_dict();
    let compressed = lz4_dict_block(&sample_block(), &dict);
    let mut ctx = DecompressContext::new().unwrap();
    let prepared = PreparedDict::new(&dict);
    ctx.decompress_into_buf(&compressed, CompressionType::Lz4, Some(&prepared))
        .unwrap();
    (ctx, compressed, prepared)
}

/// Snappy block, scratch and Snappy decoder pre-warmed.
fn setup_snappy() -> PlainCase {
    let compressed = snap::raw::Encoder::new()
        .compress_vec(&sample_block())
        .unwrap();
    let mut ctx = DecompressContext::new().unwrap();
    ctx.decompress_into_buf(&compressed, CompressionType::Snappy, None)
        .unwrap();
    (ctx, compressed)
}

/// Uncompressed block (`None` codec needs no pre-warm: neither path touches the
/// scratch buffer).
fn setup_none() -> PlainCase {
    (DecompressContext::new().unwrap(), sample_block())
}

// LZ4+dict, owned: allocates a fresh Vec for the decompressed block per call.
#[library_benchmark]
#[bench::lz4_dict(setup = setup_lz4_dict)]
fn lz4_dict_owned(case: DictCase) {
    let (mut ctx, compressed, dict) = case;
    let out = ctx
        .decompress(black_box(&compressed), CompressionType::Lz4, Some(&dict))
        .unwrap();
    black_box(out);
}

// LZ4+dict, reused scratch: the warm-GET / cache-hit path — no per-call alloc.
#[library_benchmark]
#[bench::lz4_dict(setup = setup_lz4_dict)]
fn lz4_dict_reused(case: DictCase) {
    let (mut ctx, compressed, dict) = case;
    let out = ctx
        .decompress_into_buf(black_box(&compressed), CompressionType::Lz4, Some(&dict))
        .unwrap();
    black_box(out);
}

// Snappy, owned: same per-call allocation on a non-LZ4 codec.
#[library_benchmark]
#[bench::snappy(setup = setup_snappy)]
fn snappy_owned(case: PlainCase) {
    let (mut ctx, compressed) = case;
    let out = ctx
        .decompress(black_box(&compressed), CompressionType::Snappy, None)
        .unwrap();
    black_box(out);
}

// Snappy, reused scratch.
#[library_benchmark]
#[bench::snappy(setup = setup_snappy)]
fn snappy_reused(case: PlainCase) {
    let (mut ctx, compressed) = case;
    let out = ctx
        .decompress_into_buf(black_box(&compressed), CompressionType::Snappy, None)
        .unwrap();
    black_box(out);
}

// None, owned: `data.to_vec()` — isolates the pure copy the reused path elides
// for uncompressed blocks.
#[library_benchmark]
#[bench::none(setup = setup_none)]
fn none_owned(case: PlainCase) {
    let (mut ctx, data) = case;
    let out = ctx
        .decompress(black_box(&data), CompressionType::None, None)
        .unwrap();
    black_box(out);
}

// None, reused: returns the input borrow — no copy, no allocation.
#[library_benchmark]
#[bench::none(setup = setup_none)]
fn none_reused(case: PlainCase) {
    let (mut ctx, data) = case;
    let out = ctx
        .decompress_into_buf(black_box(&data), CompressionType::None, None)
        .unwrap();
    black_box(out);
}

library_benchmark_group!(
    name = decode;
    benchmarks =
        lz4_dict_owned,
        lz4_dict_reused,
        snappy_owned,
        snappy_reused,
        none_owned,
        none_reused
);

main!(
    config = LibraryBenchmarkConfig::default()
        .tool(Callgrind::default().soft_limits([(EventKind::Ir, 5.0)]));
    library_benchmark_groups = decode
);
