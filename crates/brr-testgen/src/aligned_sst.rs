//! Block-aligned SST writer over the RocksDB C API.
//!
//! `BlockBasedTableOptions::block_align` pads every data block to a
//! `block_size` boundary so that a random block read costs exactly one
//! device page instead of straddling two — the difference between full and
//! half NVMe IOPS for brr's random-4K read path. The option exists only in
//! C++: the C API has no dedicated setter for it, and `rocksdb::Options`
//! never exposes its raw pointer, so the high-level crate cannot reach it
//! at all. This module builds the writer's options through
//! `rocksdb_get_options_from_string` — RocksDB's string parser reaches
//! every option the OPTIONS-file machinery knows, `block_align` included —
//! and drives the C `sstfilewriter` API directly.
//!
//! The full configuration is expressed in one options string (nothing is
//! inherited from a pre-configured factory), so there is no ambiguity
//! about whether string options merge with or replace a base factory.
//!
//! RocksDB rejects `block_align` combined with compression at table-build
//! time; callers validate that before constructing this writer.

use std::ffi::{CStr, CString};
use std::path::Path;
use std::ptr::null_mut;

use anyhow::{anyhow, Context, Result};
use librocksdb_sys as ffi;

/// Consume and render a C-API error out-parameter, freeing the C string.
///
/// # Safety
/// `err` must be null or a malloc'd NUL-terminated string produced by a
/// RocksDB C-API call's `errptr` out-parameter.
#[allow(unsafe_code)] // FFI boundary: RocksDB C API error-string contract.
unsafe fn take_error(err: *mut std::os::raw::c_char) -> Option<String> {
    if err.is_null() {
        return None;
    }
    let message = unsafe { CStr::from_ptr(err) }
        .to_string_lossy()
        .into_owned();
    unsafe { ffi::rocksdb_free(err.cast()) };
    Some(message)
}

/// SST writer producing block-aligned files. Mirrors the
/// `rocksdb::SstFileWriter` call surface used by `write_sst_chunk`
/// (`open`/`put`/`finish`/`file_size`) so the two backends interchange.
pub(crate) struct AlignedSstWriter {
    opts: *mut ffi::rocksdb_options_t,
    env_opts: *mut ffi::rocksdb_envoptions_t,
    writer: *mut ffi::rocksdb_sstfilewriter_t,
}

impl AlignedSstWriter {
    /// Create a writer from a RocksDB options string (see
    /// [`aligned_options_string`]).
    #[allow(unsafe_code)] // FFI boundary: options + writer construction.
    pub(crate) fn create(options_string: &str) -> Result<Self> {
        let options_cstr =
            CString::new(options_string).context("options string must not contain NUL bytes")?;
        unsafe {
            let base = ffi::rocksdb_options_create();
            let opts = ffi::rocksdb_options_create();
            let mut err = null_mut();
            ffi::rocksdb_get_options_from_string(base, options_cstr.as_ptr(), opts, &mut err);
            ffi::rocksdb_options_destroy(base);
            if let Some(message) = take_error(err) {
                ffi::rocksdb_options_destroy(opts);
                return Err(anyhow!(
                    "rocksdb_get_options_from_string({options_string:?}): {message}"
                ));
            }

            let env_opts = ffi::rocksdb_envoptions_create();
            let writer = ffi::rocksdb_sstfilewriter_create(env_opts, opts);
            Ok(Self {
                opts,
                env_opts,
                writer,
            })
        }
    }

    #[allow(unsafe_code)] // FFI boundary: sstfilewriter open.
    pub(crate) fn open(&mut self, path: &Path) -> Result<()> {
        let path_cstr = CString::new(path.to_str().context("non-UTF-8 SST path")?)
            .context("SST path must not contain NUL bytes")?;
        unsafe {
            let mut err = null_mut();
            ffi::rocksdb_sstfilewriter_open(self.writer, path_cstr.as_ptr(), &mut err);
            if let Some(message) = take_error(err) {
                return Err(anyhow!("sstfilewriter_open({}): {message}", path.display()));
            }
        }
        Ok(())
    }

    #[allow(unsafe_code)] // FFI boundary: sstfilewriter put.
    pub(crate) fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        unsafe {
            let mut err = null_mut();
            ffi::rocksdb_sstfilewriter_put(
                self.writer,
                key.as_ptr().cast(),
                key.len(),
                value.as_ptr().cast(),
                value.len(),
                &mut err,
            );
            if let Some(message) = take_error(err) {
                return Err(anyhow!("sstfilewriter_put: {message}"));
            }
        }
        Ok(())
    }

    #[allow(unsafe_code)] // FFI boundary: sstfilewriter finish.
    pub(crate) fn finish(&mut self) -> Result<()> {
        unsafe {
            let mut err = null_mut();
            ffi::rocksdb_sstfilewriter_finish(self.writer, &mut err);
            if let Some(message) = take_error(err) {
                return Err(anyhow!("sstfilewriter_finish: {message}"));
            }
        }
        Ok(())
    }

    #[allow(unsafe_code)] // FFI boundary: sstfilewriter file-size query.
    pub(crate) fn file_size(&self) -> u64 {
        let mut size = 0u64;
        unsafe { ffi::rocksdb_sstfilewriter_file_size(self.writer, &mut size) };
        size
    }
}

impl Drop for AlignedSstWriter {
    #[allow(unsafe_code)] // FFI boundary: releasing C-owned handles.
    fn drop(&mut self) {
        unsafe {
            ffi::rocksdb_sstfilewriter_destroy(self.writer);
            ffi::rocksdb_envoptions_destroy(self.env_opts);
            ffi::rocksdb_options_destroy(self.opts);
        }
    }
}
