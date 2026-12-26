//! Block decompression support.

use std::sync::OnceLock;

use crate::coding::decode_varint64;
use crate::error::{Error, Result};
use crate::format::CompressionType;

/// Pre-digested compression dictionary for efficient reuse.
///
/// Retains raw dictionary bytes (used directly by LZ4 dictionary decompression
/// via `LZ4_decompress_safe_usingDict`) and lazily constructs a
/// [`zstd::dict::DecoderDictionary`] on first Zstd use. SSTs whose blocks never
/// go through the Zstd path pay zero for the ~150 KB pre-digested dictionary.
pub struct PreparedDict {
    /// Raw dictionary bytes, retained for LZ4 dictionary decompression and as
    /// the input for lazy Zstd `DecoderDictionary` construction.
    raw: Vec<u8>,
    /// Pre-digested Zstd decoder dictionary, allocated on first access.
    ///
    /// `None` caches the outcome for a dictionary that cannot be digested (a
    /// buffer carrying the zstd dictionary magic `0xEC30A437` but a corrupt
    /// body makes `ZSTD_createDDict` return null); [`Self::decoder_dict`] then
    /// reports a clean error instead of the panic `DecoderDictionary::copy`
    /// would raise on the null pointer. This is reachable from a hostile SST.
    ///
    /// `OnceLock` stores the value inline, so once initialized the
    /// `Some(DecoderDictionary)`'s address is stable for the lifetime of this
    /// `PreparedDict` — required by the raw-pointer dance in
    /// [`DecompressContext::set_dict_unchecked`].
    decoder_dict: OnceLock<Option<zstd::dict::DecoderDictionary<'static>>>,
}

impl PreparedDict {
    /// Capture raw dictionary bytes. Cheap — defers the expensive Zstd
    /// pre-digest until the first Zstd-dict decompression on this SST.
    pub fn new(raw: &[u8]) -> Self {
        Self {
            raw: raw.to_vec(),
            decoder_dict: OnceLock::new(),
        }
    }

    /// Byte size of the original raw dictionary (for memory accounting).
    pub fn raw_len(&self) -> usize {
        self.raw.len()
    }

    /// Access the raw dictionary bytes (used by LZ4 dictionary decompression).
    pub fn raw_bytes(&self) -> &[u8] {
        &self.raw
    }

    /// Access the pre-digested Zstd decoder dictionary, building it on first use.
    ///
    /// Errors (rather than panics) when the dictionary bytes cannot be digested
    /// into a `DecoderDictionary` — a formatted zstd dictionary (magic
    /// `0xEC30A437`) with a corrupt body makes `ZSTD_createDDict` return null,
    /// which `DecoderDictionary::copy` turns into a panic. Since the dictionary
    /// comes from an untrusted SST, that would be a remote abort; probe with the
    /// fallible `DDict::try_create` first (the same `ZSTD_createDDict` under the
    /// hood, so success there guarantees `copy` will not panic) and cache the
    /// verdict.
    pub fn decoder_dict(&self) -> Result<&zstd::dict::DecoderDictionary<'static>> {
        self.decoder_dict
            .get_or_init(|| {
                #[cfg(miri)]
                {
                    None
                }
                #[cfg(not(miri))]
                {
                    zstd::dict::DDict::try_create(&self.raw)
                        .map(|_| zstd::dict::DecoderDictionary::copy(&self.raw))
                }
            })
            .as_ref()
            .ok_or_else(|| {
                #[cfg(miri)]
                {
                    zstd_unavailable_under_miri()
                }
                #[cfg(not(miri))]
                {
                    Error::Decompression("invalid zstd compression dictionary".into())
                }
            })
    }
}

// Send + Sync derived automatically: DecoderDictionary wraps DDict which is Send + Sync.

/// Under Miri, which cannot call the zstd C library, every zstd entry point
/// (`ensure_zstd`, `PreparedDict::decoder_dict`) fails with this error instead,
/// so inputs that reach zstd take the ordinary decompression-error path rather
/// than aborting the interpreter. LZ4 and Snappy are pure Rust and unaffected.
#[cfg(miri)]
fn zstd_unavailable_under_miri() -> Error {
    Error::Decompression("zstd is unavailable under Miri (C library)".into())
}

// Maximum decompressed block size (256 MiB).
//
// Rejects obviously bogus size prefixes before allocating. Real RocksDB
// blocks are at most a few megabytes; 256 MiB is generous.
const MAX_DECOMPRESSED_SIZE: u64 = 256 << 20;

/// Reject a block whose payload did not decode to exactly the length its size
/// prefix declares, as RocksDB does.
///
/// The codecs treat the prefix only as an output capacity, so they accept a
/// short payload. Returning it would hand the parser a truncated block or, from
/// a reused buffer, one padded with bytes of the previously decoded block.
fn check_decompressed_len(codec: &str, actual: usize, expected: usize) -> Result<()> {
    if actual != expected {
        return Err(Error::Decompression(format!(
            "{codec}: decompressed to {actual} bytes, size prefix says {expected}"
        )));
    }
    Ok(())
}

/// Reusable decompression context.
///
/// Holds a Zstd `Decompressor` and Snappy `Decoder` across calls, avoiding
/// the per-call cost of context initialization (~280ns per Zstd call on
/// Graviton 4). LZ4 decompression is stateless and needs no context.
///
/// Both codec contexts are allocated lazily on first use. A context that
/// only ever decompresses LZ4 blocks (the common production case) never
/// allocates the ~150 KB Zstd `DCtx` workspace.
///
/// Create one per thread or per task and reuse across block decompressions.
///
/// # Safety invariant
///
/// The internal `Decompressor<'static>`, once initialized, may hold a raw
/// pointer to a `DecoderDictionary` set via [`set_prepared_dictionary`].
/// Every code path through [`DecompressContext::decompress`] either sets a
/// fresh dictionary or clears the old one before decompressing, so a stale
/// pointer is never dereferenced. As a defense-in-depth measure, `Drop`
/// clears the dictionary reference so the `Decompressor` cannot dereference
/// a freed dict during its own teardown.
///
/// In the brr-sstdb hot path, `PreparedDict` lives in `Arc<ReadOnlySstStore>`
/// and field ordering in `StoreHandle` ensures `DecompressContext` drops first.
pub struct DecompressContext {
    /// Lazily initialized on first Zstd decompression.
    zstd: Option<zstd::bulk::Decompressor<'static>>,
    /// Lazily initialized on first Snappy decompression.
    snap: Option<snap::raw::Decoder>,
    /// Reusable buffer for [`decompress_into_buf`](Self::decompress_into_buf).
    buf: Vec<u8>,
}

impl Drop for DecompressContext {
    fn drop(&mut self) {
        // Clear any dictionary pointer so the Decompressor's own drop
        // cannot dereference a freed DecoderDictionary. Only relevant if
        // we actually allocated the Zstd context.
        if let Some(zstd) = self.zstd.as_mut() {
            let _ = zstd.set_dictionary(&[]);
        }
    }
}

impl DecompressContext {
    /// Create a new decompression context. Cheap — codec contexts are
    /// allocated lazily on first use of each codec.
    pub fn new() -> Result<Self> {
        Ok(Self {
            zstd: None,
            snap: None,
            buf: Vec::new(),
        })
    }

    /// Ensure the Zstd decompressor is allocated. Idempotent.
    ///
    /// Use this before disjoint borrows of `self.zstd` and `self.buf`
    /// (e.g. `decompress_to_buffer`) so the borrow checker can see the
    /// fields are accessed separately.
    fn ensure_zstd(&mut self) -> Result<()> {
        #[cfg(miri)]
        {
            Err(zstd_unavailable_under_miri())
        }
        #[cfg(not(miri))]
        {
            if self.zstd.is_none() {
                self.zstd = Some(
                    zstd::bulk::Decompressor::new()
                        .map_err(|e| Error::Decompression(format!("zstd ctx init: {e}")))?,
                );
            }
            Ok(())
        }
    }

    /// Ensure the Snappy decoder is allocated. Idempotent.
    fn ensure_snap(&mut self) {
        if self.snap.is_none() {
            self.snap = Some(snap::raw::Decoder::new());
        }
    }

    /// Bind a pre-digested Zstd dictionary to the internal decompressor.
    ///
    /// # Safety
    ///
    /// The `Decompressor<'static>` uses `ZSTD_DCtx_refDDict` to store a
    /// pointer to the `DDict` inside `DecoderDictionary`. This pointer is
    /// dereferenced on subsequent `decompress()` calls. The caller must
    /// ensure that `prepared` (which owns the `DecoderDictionary`) outlives
    /// this `DecompressContext`.
    #[allow(unsafe_code)]
    fn set_dict_unchecked(&mut self, prepared: &PreparedDict) -> Result<()> {
        let dict = prepared.decoder_dict()?;
        let dict_ref = unsafe { &*(dict as *const zstd::dict::DecoderDictionary<'static>) };
        self.ensure_zstd()?;
        self.zstd
            .as_mut()
            .expect("zstd ensured")
            .set_prepared_dictionary(dict_ref)
            .map_err(|e| Error::Decompression(format!("zstd set dict: {e}")))
    }

    /// Decompress a block, reusing the internal Zstd/Snappy contexts.
    ///
    /// Same semantics as the free [`decompress`] function, but amortizes
    /// context allocation across calls. The dictionary pointer is always
    /// set or cleared before each decompression, so no stale reference
    /// can be dereferenced.
    pub fn decompress(
        &mut self,
        data: &[u8],
        compression: CompressionType,
        dict: Option<&PreparedDict>,
    ) -> Result<Vec<u8>> {
        match compression {
            CompressionType::None => Ok(data.to_vec()),
            CompressionType::Snappy => {
                let decompressed_len = snap::raw::decompress_len(data)
                    .map_err(|e| Error::Decompression(format!("snappy header: {e}")))?;
                if decompressed_len as u64 > MAX_DECOMPRESSED_SIZE {
                    return Err(Error::Decompression(format!(
                        "snappy decompressed size too large: {decompressed_len}"
                    )));
                }
                self.ensure_snap();
                self.snap
                    .as_mut()
                    .expect("snap ensured")
                    .decompress_vec(data)
                    .map_err(|e| Error::Decompression(format!("snappy: {e}")))
            }
            CompressionType::Zstd => {
                let (decompressed_size, prefix_len) = decode_varint64(data)
                    .map_err(|e| Error::Decompression(format!("zstd size prefix: {e}")))?;
                if decompressed_size > MAX_DECOMPRESSED_SIZE {
                    return Err(Error::Decompression(format!(
                        "zstd decompressed size too large: {decompressed_size}"
                    )));
                }
                let compressed = &data[prefix_len..];
                match dict {
                    Some(prepared) => self.set_dict_unchecked(prepared)?,
                    None => {
                        self.ensure_zstd()?;
                        self.zstd
                            .as_mut()
                            .expect("zstd ensured")
                            .set_dictionary(&[])
                            .map_err(|e| Error::Decompression(format!("zstd clear dict: {e}")))?;
                    }
                }
                let decompressed_size = decompressed_size as usize;
                let decompressed = self
                    .zstd
                    .as_mut()
                    .expect("zstd ensured")
                    .decompress(compressed, decompressed_size)
                    .map_err(|e| Error::Decompression(format!("zstd: {e}")))?;
                check_decompressed_len("zstd", decompressed.len(), decompressed_size)?;
                Ok(decompressed)
            }
            CompressionType::Lz4 | CompressionType::Lz4hc => {
                let (decompressed_size, prefix_len) = decode_varint64(data)
                    .map_err(|e| Error::Decompression(format!("lz4 size prefix: {e}")))?;
                if decompressed_size > MAX_DECOMPRESSED_SIZE {
                    return Err(Error::Decompression(format!(
                        "lz4 decompressed size too large: {decompressed_size}"
                    )));
                }
                let decompressed_size = decompressed_size as usize;
                let compressed = &data[prefix_len..];
                let decompressed = match dict {
                    Some(prepared) => lz4_flex::block::decompress_with_dict(
                        compressed,
                        decompressed_size,
                        prepared.raw_bytes(),
                    )
                    .map_err(|e| Error::Decompression(format!("lz4+dict: {e}")))?,
                    None => lz4_flex::decompress(compressed, decompressed_size)
                        .map_err(|e| Error::Decompression(format!("lz4: {e}")))?,
                };
                check_decompressed_len("lz4", decompressed.len(), decompressed_size)?;
                Ok(decompressed)
            }
            other => Err(Error::UnsupportedCompression(other as u8)),
        }
    }

    /// Decompress into the internal reusable buffer, returning a borrowed slice.
    ///
    /// For `CompressionType::None` the input is returned directly (no copy).
    /// Otherwise the block is decompressed into `self.buf` which is reused
    /// across calls, eliminating a ~4 KB allocation per GET on the cache-hit
    /// path.
    pub fn decompress_into_buf<'a>(
        &'a mut self,
        data: &'a [u8],
        compression: CompressionType,
        dict: Option<&PreparedDict>,
    ) -> Result<&'a [u8]> {
        match compression {
            CompressionType::None => Ok(data),
            CompressionType::Snappy => {
                let decompressed_len = snap::raw::decompress_len(data)
                    .map_err(|e| Error::Decompression(format!("snappy header: {e}")))?;
                if decompressed_len as u64 > MAX_DECOMPRESSED_SIZE {
                    return Err(Error::Decompression(format!(
                        "snappy decompressed size too large: {decompressed_len}"
                    )));
                }
                self.ensure_snap();
                self.buf.resize(decompressed_len, 0);
                self.snap
                    .as_mut()
                    .expect("snap ensured")
                    .decompress(data, &mut self.buf)
                    .map_err(|e| Error::Decompression(format!("snappy: {e}")))?;
                Ok(&self.buf[..decompressed_len])
            }
            CompressionType::Zstd => {
                let (decompressed_size, prefix_len) = decode_varint64(data)
                    .map_err(|e| Error::Decompression(format!("zstd size prefix: {e}")))?;
                if decompressed_size > MAX_DECOMPRESSED_SIZE {
                    return Err(Error::Decompression(format!(
                        "zstd decompressed size too large: {decompressed_size}"
                    )));
                }
                let compressed = &data[prefix_len..];
                match dict {
                    Some(prepared) => self.set_dict_unchecked(prepared)?,
                    None => {
                        self.ensure_zstd()?;
                        self.zstd
                            .as_mut()
                            .expect("zstd ensured")
                            .set_dictionary(&[])
                            .map_err(|e| Error::Decompression(format!("zstd clear dict: {e}")))?;
                    }
                }
                let decompressed_size = decompressed_size as usize;
                self.buf.clear();
                self.buf.reserve(decompressed_size);
                self.zstd
                    .as_mut()
                    .expect("zstd ensured")
                    .decompress_to_buffer(compressed, &mut self.buf)
                    .map_err(|e| Error::Decompression(format!("zstd: {e}")))?;
                check_decompressed_len("zstd", self.buf.len(), decompressed_size)?;
                Ok(&self.buf)
            }
            CompressionType::Lz4 | CompressionType::Lz4hc => {
                let (decompressed_size, prefix_len) = decode_varint64(data)
                    .map_err(|e| Error::Decompression(format!("lz4 size prefix: {e}")))?;
                if decompressed_size > MAX_DECOMPRESSED_SIZE {
                    return Err(Error::Decompression(format!(
                        "lz4 decompressed size too large: {decompressed_size}"
                    )));
                }
                let decompressed_size = decompressed_size as usize;
                let compressed = &data[prefix_len..];
                self.buf.resize(decompressed_size, 0);
                let written = match dict {
                    Some(prepared) => lz4_flex::block::decompress_into_with_dict(
                        compressed,
                        &mut self.buf,
                        prepared.raw_bytes(),
                    )
                    .map_err(|e| Error::Decompression(format!("lz4+dict: {e}")))?,
                    None => lz4_flex::block::decompress_into(compressed, &mut self.buf)
                        .map_err(|e| Error::Decompression(format!("lz4: {e}")))?,
                };
                check_decompressed_len("lz4", written, decompressed_size)?;
                Ok(&self.buf[..decompressed_size])
            }
            other => Err(Error::UnsupportedCompression(other as u8)),
        }
    }
}

/// Decompress a block based on its compression type.
///
/// Convenience wrapper that creates a fresh [`DecompressContext`] per call.
/// Prefer [`DecompressContext::decompress`] on the hot path to amortize
/// context initialization (~280ns for Zstd).
pub fn decompress(
    data: &[u8],
    compression: CompressionType,
    dict: Option<&PreparedDict>,
) -> Result<Vec<u8>> {
    DecompressContext::new()?.decompress(data, compression, dict)
}

#[cfg(test)]
mod tests;
