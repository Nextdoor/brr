//! Fetch stage: write a file's bytes into staging.
//!
//! Bytes can arrive out of order from multiple concurrent ranges; each range
//! writes at its own offset into the pre-allocated staging file. Local files
//! stream through a single blocking copy; object-store files fan out into
//! bounded byte ranges. Steady-state writes go through `O_DIRECT` (see
//! [`super::directio`]); startup and the `file://` path stay buffered.

use std::io;
use std::path::Path;
use std::sync::Arc;

use futures::StreamExt;
use object_store::path::Path as ObjPath;
use object_store::{GetOptions, GetRange, ObjectStore};
use url::Url;

use super::directio;
use super::{DownloadError, DownloadMode, Downloader};
use crate::manifest::FileInfo;
use crate::util::{format_error_chain, parse_s3_url};

impl Downloader {
    /// Fetch stage: write the file's bytes into `dest_path` inside staging.
    ///
    /// `mode` selects the staging write strategy: steady-state writes with
    /// `O_DIRECT` (Linux, see [`super::directio`]); startup and the `file://`
    /// path stay buffered.
    pub(super) async fn fetch_to_staging(
        &self,
        file: &FileInfo,
        dest_path: &Path,
        mode: DownloadMode,
    ) -> Result<(), DownloadError> {
        let url = file.url();
        match url.scheme() {
            "file" => self.fetch_file_to_staging(url.path(), dest_path).await,
            "s3" => {
                self.fetch_object_store_to_staging(url, file, dest_path, mode)
                    .await
            }
            scheme => Err(DownloadError::UnsupportedScheme(scheme.to_string())),
        }
    }

    /// Local-filesystem fetch path. Streams source → staging via a blocking
    /// task so we don't tie up the async runtime on disk I/O.
    async fn fetch_file_to_staging(
        &self,
        source_path: &str,
        dest_path: &Path,
    ) -> Result<(), DownloadError> {
        let source = source_path.to_string();
        let dest = dest_path.to_path_buf();
        let fetch_bytes = self.metrics.fetch_bytes.clone();
        tokio::task::spawn_blocking(move || -> Result<(), DownloadError> {
            use std::io::{Read, Write};

            let map_err = |e| DownloadError::FileError {
                path: source.clone(),
                source: e,
            };

            let mut src = std::fs::File::open(&source).map_err(&map_err)?;
            let mut dst = std::fs::File::create(&dest).map_err(&map_err)?;
            let mut buf = vec![0u8; 256 * 1024];
            loop {
                let n = src.read(&mut buf).map_err(&map_err)?;
                if n == 0 {
                    break;
                }
                dst.write_all(&buf[..n]).map_err(&map_err)?;
                fetch_bytes.increment(n as u64);
            }
            dst.sync_all().map_err(&map_err)?;
            Ok(())
        })
        .await
        .map_err(|e| io::Error::other(format!("blocking fetch task panicked: {e}")))?
    }

    /// Object-store fetch path with intra-file fanout.
    async fn fetch_object_store_to_staging(
        &self,
        url: &Url,
        file: &FileInfo,
        dest_path: &Path,
        mode: DownloadMode,
    ) -> Result<(), DownloadError> {
        let (store, path) = if let Some(ref s) = self.object_store {
            let path = ObjPath::parse(url.path()).map_err(|e| DownloadError::ObjectStoreError {
                url: url.to_string(),
                error: format_error_chain(&e),
            })?;
            (s.clone(), path)
        } else {
            parse_s3_url(url).map_err(|e| DownloadError::ObjectStoreError {
                url: url.to_string(),
                error: format_error_chain(&e),
            })?
        };

        let total_size = file.size_bytes;
        let dest = dest_path.to_path_buf();
        let want_direct = mode.wants_direct_io();

        // Open and pre-allocate the staging file on the blocking pool. ftruncate
        // up front means each range can pwrite at its offset without
        // coordinating extends. `direct_io` reflects what is actually in effect
        // after any EINVAL fallback to buffered.
        let (staging_file, direct_io) = {
            let dest = dest.clone();
            tokio::task::spawn_blocking(move || -> io::Result<(std::fs::File, bool)> {
                directio::open_for_write(&dest, total_size, want_direct)
            })
            .await
            .map_err(|e| io::Error::other(format!("blocking open task panicked: {e}")))??
        };
        let staging_file = Arc::new(staging_file);

        let range_size = directio::range_size(self.options.range_size_bytes.get(), direct_io);
        let n_ranges = if total_size == 0 {
            1
        } else {
            total_size.div_ceil(range_size)
        };
        let fanout = self.options.intra_file_fanout(mode);

        tracing::debug!(
            url = %url,
            store_file = %dest.display(),
            bytes = total_size,
            ranges = n_ranges,
            range_size,
            fanout,
            direct_io,
            "phase=fetch.start"
        );

        let ctx = RangeFetch {
            store: &*store,
            path: &path,
            url,
            staging_file: staging_file.clone(),
            range_budget: &self.range_budget,
            fetch_bytes: self.metrics.fetch_bytes.clone(),
            range_retries: self.metrics.fetch_retries_range.clone(),
            n_ranges,
            direct_io,
        };

        let mut stream = futures::stream::iter((0..n_ranges).map(|i| {
            let start = i * range_size;
            // total_size == 0 → single empty range [0, 0)
            let end = if total_size == 0 {
                0
            } else {
                (start + range_size).min(total_size)
            };
            ctx.fetch(start..end, i)
        }))
        .buffer_unordered(fanout);

        while let Some(result) = stream.next().await {
            result?;
        }

        // Durably flush the file before releasing the fetch permit. On the
        // O_DIRECT path, directio trims the alignment padding back to true size.
        tokio::task::spawn_blocking({
            let f = staging_file.clone();
            move || directio::finish_write(&f, total_size, direct_io)
        })
        .await
        .map_err(|e| io::Error::other(format!("blocking fsync task panicked: {e}")))??;

        Ok(())
    }
}

/// Per-file context for fetching one object's byte ranges.
///
/// Built once per object in [`Downloader::fetch_object_store_to_staging`] and
/// shared by reference across the concurrent range fetches, so the transport
/// handle, destination, and metric counters are named once instead of
/// threaded through every range call.
pub(super) struct RangeFetch<'a> {
    pub(super) store: &'a dyn ObjectStore,
    pub(super) path: &'a ObjPath,
    pub(super) url: &'a Url,
    pub(super) staging_file: Arc<std::fs::File>,
    /// Global in-flight range budget shared across all downloaders — one
    /// permit is held for the duration of each stream attempt.
    pub(super) range_budget: &'a tokio::sync::Semaphore,
    pub(super) fetch_bytes: metrics::Counter,
    pub(super) range_retries: metrics::Counter,
    /// Total range count for this object — used only for log context.
    pub(super) n_ranges: u64,
    /// When true, writes go through the O_DIRECT-aligned accumulator instead of
    /// pwriting each chunk directly (steady-state reconcile, post-fallback).
    pub(super) direct_io: bool,
}

impl RangeFetch<'_> {
    /// Fetch one byte range and write it at its offset in the staging file,
    /// retrying the whole range on transport errors.
    ///
    /// Streams the response body and writes each chunk as it arrives, so the
    /// in-flight heap footprint is bounded by the transport's chunk size
    /// (plus, on the direct path, one accumulator) rather than the full range
    /// size. With the configured defaults (`file_concurrency ×
    /// intra_file_fanout × range_size_bytes` would otherwise pin gigabytes of
    /// buffered range bodies), this keeps the bounded-memory contract.
    ///
    /// Retries the range as a whole on transport errors. The spec allows
    /// either refetch or resume-from-consumed; refetch keeps each attempt
    /// all-or-nothing — partial writes from a torn body get overwritten by
    /// the next attempt at the same offset, so sibling ranges never observe
    /// torn state.
    pub(super) async fn fetch(
        &self,
        range: std::ops::Range<u64>,
        range_idx: u64,
    ) -> Result<(), DownloadError> {
        const MAX_RANGE_RETRIES: u32 = 5;
        const BASE_DELAY_MS: u64 = 250;
        const MAX_DELAY_MS: u64 = 5_000;

        let start_offset = range.start;
        let len = range.end.saturating_sub(range.start);

        if len == 0 {
            // Empty range — only happens when total_size == 0. Nothing to fetch.
            return Ok(());
        }

        let mut attempt = 0u32;
        loop {
            // One budget permit per attempt, released before any backoff
            // sleep so a range waiting out a retry delay is not counted as
            // in-flight. The budget is global (shared across keyspaces);
            // acquisition order is FIFO, so starved ranges make progress as
            // permits free up.
            let attempt_result = {
                let _permit =
                    self.range_budget.acquire().await.map_err(|e| {
                        io::Error::other(format!("range budget semaphore closed: {e}"))
                    })?;
                self.stream_attempt(start_offset, len).await
            };
            match attempt_result {
                Ok(()) => return Ok(()),
                Err(e) if attempt < MAX_RANGE_RETRIES => {
                    attempt += 1;
                    self.range_retries.increment(1);
                    // The dominant range failure is a benign mid-stream resume that
                    // hands back a non-206 (no Content-Range) under heavy fanout;
                    // re-issuing the GET fixes it, so the first retry is immediate.
                    // Later attempts back off exponentially to absorb genuine
                    // throttling / transient outages.
                    let delay_ms = if attempt == 1 {
                        0
                    } else {
                        (BASE_DELAY_MS * 2u64.pow(attempt - 2)).min(MAX_DELAY_MS)
                    };
                    tracing::warn!(
                        error = %format_error_chain(&e),
                        attempt,
                        max_retries = MAX_RANGE_RETRIES,
                        delay_ms,
                        url = %self.url,
                        range_idx,
                        n_ranges = self.n_ranges,
                        range_start = range.start,
                        range_end = range.end,
                        "phase=fetch.range.retry"
                    );
                    if delay_ms > 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Stream a single range attempt: issue the GET, then write each chunk at
    /// the offset it covers through the per-range [`directio::StagingWriter`].
    ///
    /// On any transport error mid-stream this returns `Err` so the caller can
    /// retry the range from `start_offset` — the next attempt overwrites any
    /// torn prefix, so partial state is not observable to sibling ranges or
    /// the verify step. On the direct path a dropped writer's unflushed bytes
    /// are discarded; the retry rewrites the same aligned offsets from scratch.
    ///
    /// Enforces that the response delivers exactly `expected_len` bytes for the
    /// requested range. object_store's resume-after-error path re-validates only
    /// the ETag of the resumed response, not that it is a `206 Partial Content`
    /// with the matching `Content-Range`; a malformed resume can therefore yield
    /// too few bytes or a full-object `200` (too many). Both cases would
    /// otherwise be written blindly at a running offset and only caught later by
    /// the whole-file SHA-256 (forcing a full re-download). The bounds check
    /// refuses to write past `start_offset + expected_len`, and the trailing
    /// length check rejects a short delivery, so the caller's per-range retry
    /// recovers without touching sibling ranges.
    pub(super) async fn stream_attempt(
        &self,
        start_offset: u64,
        expected_len: u64,
    ) -> Result<(), DownloadError> {
        let range_end = start_offset + expected_len;
        let opts = GetOptions {
            range: Some(GetRange::Bounded(start_offset..range_end)),
            ..GetOptions::default()
        };
        let mut stream = self
            .store
            .get_opts(self.path, opts)
            .await
            .map_err(|e| DownloadError::ObjectStoreError {
                url: self.url.to_string(),
                error: format_error_chain(&e),
            })?
            .into_stream();
        let mut offset = start_offset;
        let mut writer =
            directio::StagingWriter::new(self.staging_file.clone(), start_offset, self.direct_io);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| DownloadError::ObjectStoreError {
                url: self.url.to_string(),
                error: format_error_chain(&e),
            })?;
            let chunk_len = chunk.len();
            if chunk_len == 0 {
                continue;
            }
            if offset + chunk_len as u64 > range_end {
                // Stream is delivering more than the requested range (e.g. a
                // full-object 200 from a mis-resumed fetch). Refuse to write past
                // the boundary; the caller refetches this range.
                return Err(DownloadError::IncompleteRange {
                    url: self.url.to_string(),
                    expected: expected_len,
                    actual: offset + chunk_len as u64 - start_offset,
                });
            }
            writer.push(chunk, offset).await?;
            self.fetch_bytes.increment(chunk_len as u64);
            offset += chunk_len as u64;
        }
        let actual_len = offset - start_offset;
        if actual_len != expected_len {
            // Stream delivered fewer bytes than the requested range (e.g. a
            // truncated mis-resumed fetch). Trailing bytes would otherwise stay
            // zero from the up-front ftruncate and only fail the whole-file hash.
            return Err(DownloadError::IncompleteRange {
                url: self.url.to_string(),
                expected: expected_len,
                actual: actual_len,
            });
        }
        // Flush the O_DIRECT tail; a no-op for the buffered path and for a range
        // that ends on a block boundary.
        writer.finish().await?;
        Ok(())
    }
}
