//! Fuzz target for *dictionary-based* block decompression.
//!
//! The compression dictionary is stored **inside** the SST file (read at open
//! time in `reader.rs`), and block bodies are then decompressed *through it* via
//! `LZ4_decompress_safe_usingDict` and zstd's `DecoderDictionary` — the latter
//! through the documented unsafe raw-pointer dance in `compression.rs`
//! (`DecompressContext::set_dict_unchecked`). Both the dictionary bytes and the
//! compressed bytes are untrusted (object-store data).
//!
//! The sibling `decompress` target only ever passes `None`, so until now the
//! entire dictionary path — the FFI calls *and* the pointer-lifetime invariant —
//! was unfuzzed. This target closes that gap.
//!
//! ## Input layout
//!
//! ```text
//! [dict_len: u16 LE][dict bytes][compressed block body]
//! ```
//!
//! A single file therefore carries both untrusted inputs. The block body is the
//! same form the production read path hands to `decompress` (for Zstd/LZ4 a
//! varint decompressed-size prefix followed by the codec payload), so a real
//! dict-compressed block from `gen_fuzz_seeds` maps directly. The body is fed to
//! every codec: the codec that produced a seed decompresses successfully —
//! exercising the FFI happy path with a live dictionary — while the others
//! stress the malformed-prefix path.
//!
//! ## Why a single reused context
//!
//! `DecompressContext` is reused across codecs and interleaves dict / no-dict
//! calls, which is what exercises the dictionary **set → clear → set**
//! transitions (and, on drop, the dictionary-clearing teardown) that the
//! `set_dict_unchecked` safety invariant depends on. A fresh-context-per-call
//! harness would never stress a stale dictionary pointer.

#![no_main]

use brr_sstfile::{decompress, CompressionType, DecompressContext, PreparedDict};
use libfuzzer_sys::fuzz_target;

/// Every codec is tried on each body so one input drives both the dict happy
/// path (for the codec that produced it) and the malformed-prefix path (for the
/// rest). `None` is included so the reused context exercises the dict→no-dict
/// transition.
const CODECS: [CompressionType; 5] = [
    CompressionType::Zstd,
    CompressionType::Lz4,
    CompressionType::Lz4hc,
    CompressionType::Snappy,
    CompressionType::None,
];

fuzz_target!(|data: &[u8]| {
    // Split the input into the dictionary and the compressed block body.
    if data.len() < 2 {
        return;
    }
    let dict_len = u16::from_le_bytes([data[0], data[1]]) as usize;
    let rest = &data[2..];
    let dict_len = dict_len.min(rest.len());
    let (dict_bytes, body) = rest.split_at(dict_len);

    let prepared = PreparedDict::new(dict_bytes);

    // One context reused across codecs and dict/no-dict calls — this is what
    // stresses the dictionary set→clear→set transitions and the drop-time
    // dictionary clear that the unsafe pointer dance relies on.
    let Ok(mut ctx) = DecompressContext::new() else {
        return;
    };

    for codec in CODECS {
        // Owned path: lz4 `decompress_with_dict`, zstd `set_dict` + `decompress`.
        let _ = decompress(body, codec, Some(&prepared));
        let _ = ctx.decompress(body, codec, Some(&prepared));
        // Clear the dictionary between dict calls to exercise the transition.
        let _ = ctx.decompress(body, codec, None);
        // Buffered path: lz4 `decompress_into_with_dict`, zstd
        // `decompress_to_buffer`. The returned borrow is dropped immediately so
        // the next iteration can re-borrow the context.
        let _ = ctx.decompress_into_buf(body, codec, Some(&prepared));
    }
});
