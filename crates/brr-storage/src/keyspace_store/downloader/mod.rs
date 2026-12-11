//! Download pipeline that fills the [`ContentStore`] from manifest sources.
//!
//! The `Downloader` is the only path from a manifest's `path` URL to a
//! verified file inside the content-addressable store. Given a set of
//! `FileInfo` targets it fetches each missing file from `file://` or `s3://`,
//! verifies its SHA-256 against the manifest digest, and inserts it into the
//! store. The [`ContentStore`] it fills is passed in per call — the
//! downloader owns the transport (object store, range fanout) and the
//! orchestration (concurrency, retry, progress), the store owns the on-disk
//! layout.
//!
//! The pipeline shape is specified in `docs/specs/content-store.md`. Each
//! file passes through a semaphore-bounded fetch stage (intra-file fanout
//! across byte ranges, each writing at its own offset), followed by a
//! verification step gated by the CPU-derived verify budget (sequential
//! SHA-256 read). Startup uses plain buffered I/O — see the spec's "Page Cache
//! Isolation" section for why it deliberately leaves the bytes resident.
//! Steady-state both writes the download and reads it back for verification
//! with `O_DIRECT` (Linux), so a background update neither populates nor evicts
//! the warm pages the data plane is serving from (see [`directio`]).

mod directio;
mod error;
mod fetch;
mod options;
mod verify;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use brr_metrics::download::DownloadMetrics;
use brr_metrics::storage::KeyspaceFetchProgress;
use futures::StreamExt;
use object_store::ObjectStore;
use tokio::sync::Semaphore;

/// Default ceiling on concurrent byte-range fetches across every keyspace
/// sharing a range budget (see [`Downloader::set_range_budget`]).
///
/// Sized against the transport's per-attempt timeout: each in-flight range
/// must stream its full `range_size_bytes` before `s3_request_timeout_secs`
/// expires, so the aggregate stream count — not per-keyspace tuning — decides
/// whether streams finish or collectively starve and time out. 256 ranges at
/// the default 32 MiB need an aggregate ~72 MB/s to stay above the default
/// 120s timeout floor, comfortably under any production NIC, while still
/// leaving each stream several MB/s on a 12.5 Gbps link.
pub(crate) const DEFAULT_GLOBAL_RANGE_CONCURRENCY: usize = 256;

use super::content_store::ContentStore;
use crate::manifest::FileInfo;

pub use error::DownloadError;
pub use options::DownloadMode;
pub(crate) use options::DownloadOptions;

#[cfg(test)]
use crate::manifest::Sha256Digest;

/// Per-cycle byte totals for the `phase=reconcile.status` log's `fetch_mbps` /
/// `verify_mbps` columns. The in-flight counts in that log come straight from
/// [`DownloadMetrics`], whose in-flight gauges are readable.
#[derive(Default)]
struct CycleStats {
    fetch_bytes: AtomicU64,
    verify_bytes: AtomicU64,
}

/// Fills a [`ContentStore`] from manifest sources, verified and bounded.
///
/// Owns the object store used for `s3://` downloads, the pipeline tuning
/// knobs, and the metric handles. Stateless across calls otherwise — the
/// store being filled is supplied per [`ensure_files`](Downloader::ensure_files).
pub struct Downloader {
    object_store: Option<Arc<dyn ObjectStore>>,
    options: DownloadOptions,
    metrics: DownloadMetrics,
    /// Ceiling on concurrent in-flight byte-range fetches.
    ///
    /// Shared across every keyspace's downloader (installed by the
    /// coordinator via [`set_range_budget`](Self::set_range_budget)) so the
    /// aggregate stays bounded no matter how many keyspaces reconcile
    /// concurrently — per-keyspace ceilings would multiply into an unbounded
    /// stream count and collapse into mass request timeouts. The per-keyspace
    /// knobs (`file_concurrency`, `intra_file_fanout`) shape how one keyspace
    /// spends the budget; this bounds what all of them spend together.
    range_budget: Arc<Semaphore>,
    /// Ceiling on concurrent verification hashes.
    ///
    /// Shared across every keyspace's downloader, like [`Self::range_budget`],
    /// and independent of the download bounds: hashing is CPU-bound, so the
    /// right ceiling is core count, not stream count. Without it, verify
    /// dispatch is bounded only by the blocking pool (32 threads on a
    /// handful of cores), oversubscribing the CPU and crowding the same pool
    /// the fetch path needs for staging writes and fsyncs.
    verify_budget: Arc<Semaphore>,
}

impl Default for Downloader {
    fn default() -> Self {
        Self::new()
    }
}

impl Downloader {
    /// Create a downloader with default tuning and no object store.
    ///
    /// The range and verify budgets start as private semaphores (sized
    /// [`DEFAULT_GLOBAL_RANGE_CONCURRENCY`] and the machine's core count
    /// respectively), so a standalone downloader is bounded on its own;
    /// production replaces both with the coordinator's shared budgets via
    /// [`set_range_budget`](Self::set_range_budget) and
    /// [`set_verify_budget`](Self::set_verify_budget).
    pub fn new() -> Self {
        Self {
            object_store: None,
            options: DownloadOptions::default(),
            metrics: DownloadMetrics::new(),
            range_budget: Arc::new(Semaphore::new(DEFAULT_GLOBAL_RANGE_CONCURRENCY)),
            verify_budget: Arc::new(Semaphore::new(crate::cpu::effective_cpu_cores().max(1))),
        }
    }

    /// Set the object store to use for S3 downloads instead of `parse_s3_url()`.
    pub(crate) fn set_object_store(&mut self, store: Arc<dyn ObjectStore>) {
        self.object_store = Some(store);
    }

    /// Install a range budget shared with other downloaders.
    ///
    /// The coordinator passes the same semaphore to every keyspace's
    /// downloader so concurrent reconciliations draw from one global pool of
    /// in-flight range fetches.
    pub(crate) fn set_range_budget(&mut self, budget: Arc<Semaphore>) {
        self.range_budget = budget;
    }

    /// Install a verify budget shared with other downloaders.
    ///
    /// Same sharing contract as [`set_range_budget`](Self::set_range_budget):
    /// the coordinator passes one semaphore to every keyspace's downloader so
    /// concurrent reconciliations hash within a single CPU-derived ceiling.
    pub(crate) fn set_verify_budget(&mut self, budget: Arc<Semaphore>) {
        self.verify_budget = budget;
    }

    /// Override the pipeline knobs (range size, fanout, file concurrency).
    pub(crate) fn set_options(&mut self, options: DownloadOptions) {
        self.options = options;
    }

    /// Ensure all files exist in the store (download missing, verify, insert).
    ///
    /// `mode` selects file-level fetch concurrency and intra-file range fanout.
    /// `progress` is the caller's per-keyspace progress
    /// gauge bundle — stamped with this cycle's expected totals at the start
    /// (even when there is nothing to fetch) and advanced per completed file.
    /// Returns the number of files actually downloaded this call
    /// (already-present files are skipped).
    pub(crate) async fn ensure_files(
        &self,
        store: &ContentStore,
        files: &[&FileInfo],
        mode: DownloadMode,
        progress: &KeyspaceFetchProgress,
    ) -> Result<usize, DownloadError> {
        self.ensure_files_inner(store, files, mode, &self.options, progress)
            .await
    }

    /// Test-only entry point that overrides `startup_file_concurrency` when
    /// `concurrency > 0` and always runs in [`DownloadMode::Startup`].
    #[cfg(test)]
    pub(crate) async fn ensure_files_with_concurrency(
        &self,
        store: &ContentStore,
        files: &[&FileInfo],
        concurrency: usize,
    ) -> Result<usize, DownloadError> {
        let mut options = self.options;
        if concurrency > 0 {
            options.startup_file_concurrency = concurrency;
        }
        let progress = KeyspaceFetchProgress::new("test");
        self.ensure_files_inner(store, files, DownloadMode::Startup, &options, &progress)
            .await
    }

    /// Test-only: fetch a single file to staging and compute its actual digest.
    ///
    /// Bypasses the per-file retry layer. Runs the post-write SHA-256 pass
    /// but does not compare against the manifest digest, so callers can
    /// observe checksum mismatches and corruption from the outside.
    #[cfg(test)]
    pub(crate) async fn download(
        &self,
        store: &ContentStore,
        file: &FileInfo,
    ) -> Result<(std::path::PathBuf, Sha256Digest), DownloadError> {
        store.prepare_staging()?;
        let dest_path = store.staging_dir().join(file.store_filename());
        self.fetch_to_staging(file, &dest_path, DownloadMode::Startup)
            .await?;
        let digest =
            directio::compute_staging_digest(&dest_path, &self.metrics.verify_bytes, false).await?;
        Ok((dest_path, digest))
    }

    async fn ensure_files_inner(
        &self,
        store: &ContentStore,
        files: &[&FileInfo],
        mode: DownloadMode,
        options: &DownloadOptions,
        progress: &KeyspaceFetchProgress,
    ) -> Result<usize, DownloadError> {
        store.prepare_staging()?;

        // Filter to files not already in store, then sort largest-first.
        //
        // Buffer-unordered scheduling is LPT-optimal when the longest jobs
        // enter the queue first: the 2 GiB long-pole file overlaps the
        // entire small-file tail instead of finishing alone after every
        // short download has already drained.
        let mut missing: Vec<&FileInfo> = files
            .iter()
            .filter(|f| !store.contains(f))
            .copied()
            .collect();
        missing.sort_by_key(|f| std::cmp::Reverse(f.size_bytes));

        let to_fetch = missing.len();
        let total_bytes: u64 = missing.iter().map(|f| f.size_bytes).sum();
        // Stamped before the empty-cycle return so a no-op cycle clears the
        // previous cycle's gauges to 0/0 instead of leaving them dangling.
        progress.begin_cycle(to_fetch, total_bytes);
        if missing.is_empty() {
            return Ok(0);
        }

        let file_concurrency = options.file_concurrency(mode);
        let fetch_semaphore = Arc::new(Semaphore::new(file_concurrency));
        let cycle_stats = Arc::new(CycleStats::default());

        tracing::info!(
            mode = mode.label(),
            files = to_fetch,
            bytes_total = total_bytes,
            file_concurrency,
            range_size_bytes = options.range_size_bytes,
            intra_file_fanout = options.intra_file_fanout(mode),
            "phase=reconcile.start"
        );

        let pipeline_start = Instant::now();
        let mut downloaded_count = 0usize;
        let mut first_error: Option<DownloadError> = None;
        let mut bytes_done: u64 = 0;
        let mut last_status = Instant::now();

        // Per-file futures coordinate their own fetch-permit acquisition and
        // verify-stage dispatch. The outer stream lets multiple files
        // overlap, so a new file can begin fetching while an older one is
        // still hashing on the blocking pool. `mode` flows down to select the
        // staging I/O strategy — steady-state writes *and* verifies with
        // O_DIRECT so a background update neither populates nor evicts the
        // serving page cache.
        let futures: Vec<_> = missing
            .iter()
            .map(|file| {
                let sem = fetch_semaphore.clone();
                let stats = cycle_stats.clone();
                self.download_verify_insert_with_retry(store, file, sem, stats, mode)
            })
            .collect();

        let stream_concurrency = file_concurrency.saturating_mul(2).max(1);
        let mut stream = futures::stream::iter(futures).buffer_unordered(stream_concurrency);

        while let Some(result) = stream.next().await {
            match result {
                Ok(bytes) => {
                    downloaded_count += 1;
                    bytes_done += bytes;
                    progress.record_file_done(bytes);
                    if last_status.elapsed() >= std::time::Duration::from_secs(5) {
                        log_status(
                            mode,
                            pipeline_start.elapsed(),
                            to_fetch,
                            downloaded_count,
                            file_concurrency,
                            total_bytes,
                            bytes_done,
                            &cycle_stats,
                            &self.metrics,
                        );
                        last_status = Instant::now();
                    }
                }
                Err(e) => {
                    tracing::error!(error = %e, "phase=file.failed");
                    if first_error.is_none() {
                        first_error = Some(e);
                    }
                }
            }
        }

        let elapsed = pipeline_start.elapsed();
        let mbps = if elapsed.as_secs_f64() > 0.0 {
            (bytes_done as f64) / 1_000_000.0 / elapsed.as_secs_f64()
        } else {
            0.0
        };
        tracing::info!(
            mode = mode.label(),
            elapsed_secs = elapsed.as_secs_f64(),
            files_downloaded = downloaded_count,
            files_attempted = to_fetch,
            bytes_done,
            aggregate_mbps = mbps,
            "phase=reconcile.done"
        );

        if let Some(err) = first_error {
            return Err(err);
        }

        Ok(downloaded_count)
    }

    /// Fetch one file, verify it, insert into the store. Returns the bytes
    /// added so the pipeline can compute throughput.
    async fn download_verify_insert(
        &self,
        store: &ContentStore,
        file: &FileInfo,
        fetch_semaphore: Arc<Semaphore>,
        cycle_stats: &CycleStats,
        mode: DownloadMode,
    ) -> Result<u64, DownloadError> {
        let staging_path = store.staging_dir().join(file.store_filename());
        let file_start = Instant::now();

        // Fetch stage: bounded by the file-level semaphore.
        let permit = fetch_semaphore
            .acquire_owned()
            .await
            .map_err(|e| std::io::Error::other(format!("fetch semaphore closed: {e}")))?;
        // The guard guarantees decrement on every exit path — including
        // future cancellation between increment and the explicit decrement,
        // which would otherwise leak the gauge upward.
        let fetch_guard = self.metrics.enter_fetch();
        let fetch_result = self.fetch_to_staging(file, &staging_path, mode).await;
        let fetch_elapsed = file_start.elapsed();
        drop(fetch_guard);
        // Drop the permit *before* the verify stage: the verify budget must
        // never be awaited while holding a fetch permit, so a slow or queued
        // hash cannot block the next file's fetch from starting.
        drop(permit);

        fetch_result?;
        cycle_stats
            .fetch_bytes
            .fetch_add(file.size_bytes, Ordering::Relaxed);

        let fetch_mbps = if fetch_elapsed.as_secs_f64() > 0.0 {
            (file.size_bytes as f64) / 1_000_000.0 / fetch_elapsed.as_secs_f64()
        } else {
            0.0
        };
        tracing::debug!(
            store_file = %file.store_filename(),
            bytes = file.size_bytes,
            duration_secs = fetch_elapsed.as_secs_f64(),
            effective_mbps = fetch_mbps,
            "phase=fetch.done"
        );

        // Verify stage: independent of the fetch semaphore, bounded by the
        // CPU-derived verify budget. Hashing is CPU-bound, so dispatching
        // more concurrent hashes than cores only adds scheduling thrash and
        // crowds the blocking pool the fetch path needs for staging writes.
        // The permit is acquired after the fetch permit is dropped, so a
        // file waiting to hash never blocks another file's fetch, and the
        // in-flight gauge counts files actually hashing, not queued ones.
        let verify_permit =
            self.verify_budget.acquire().await.map_err(|e| {
                std::io::Error::other(format!("verify budget semaphore closed: {e}"))
            })?;
        let verify_guard = self.metrics.enter_verify();
        let verify_start = Instant::now();
        let verify_result = verify::verify_staging(&staging_path, file, &self.metrics, mode).await;
        drop(verify_guard);
        drop(verify_permit);
        verify_result?;
        cycle_stats
            .verify_bytes
            .fetch_add(file.size_bytes, Ordering::Relaxed);
        let verify_elapsed = verify_start.elapsed();
        let verify_mbps = if verify_elapsed.as_secs_f64() > 0.0 {
            (file.size_bytes as f64) / 1_000_000.0 / verify_elapsed.as_secs_f64()
        } else {
            0.0
        };
        tracing::debug!(
            store_file = %file.store_filename(),
            duration_secs = verify_elapsed.as_secs_f64(),
            effective_mbps = verify_mbps,
            "phase=verify.done"
        );

        // Insert stage.
        store.insert(&staging_path, file)?;
        let total = file_start.elapsed();
        self.metrics.file_duration.record(total.as_secs_f64());
        tracing::debug!(
            store_file = %file.store_filename(),
            total_duration_secs = total.as_secs_f64(),
            "phase=link.done"
        );

        Ok(file.size_bytes)
    }

    /// Retry wrapper around [`download_verify_insert`].
    ///
    /// Retries up to 3 times with exponential backoff (500ms base, 2x growth,
    /// 10s cap). Non-retryable errors (invalid URL, unsupported scheme) fail
    /// immediately. Checksum mismatches are retried with elevated logging since
    /// they may indicate transport corruption.
    async fn download_verify_insert_with_retry(
        &self,
        store: &ContentStore,
        file: &FileInfo,
        fetch_semaphore: Arc<Semaphore>,
        cycle_stats: Arc<CycleStats>,
        mode: DownloadMode,
    ) -> Result<u64, DownloadError> {
        const MAX_RETRIES: u32 = 3;
        const BASE_DELAY_MS: u64 = 500;
        const MAX_DELAY_MS: u64 = 10_000;

        let mut attempt = 0u32;
        loop {
            match self
                .download_verify_insert(store, file, fetch_semaphore.clone(), &cycle_stats, mode)
                .await
            {
                Ok(bytes) => return Ok(bytes),
                Err(e) if e.is_retryable() && attempt < MAX_RETRIES => {
                    attempt += 1;
                    self.metrics.fetch_retries_file.increment(1);
                    let delay_ms = (BASE_DELAY_MS * 2u64.pow(attempt - 1)).min(MAX_DELAY_MS);
                    if matches!(e, DownloadError::Verification(_)) {
                        tracing::error!(
                            error = %e,
                            attempt,
                            max_retries = MAX_RETRIES,
                            delay_ms,
                            url = %file.url(),
                            "phase=verify.mismatch retrying"
                        );
                    } else {
                        tracing::warn!(
                            error = %e,
                            attempt,
                            max_retries = MAX_RETRIES,
                            delay_ms,
                            url = %file.url(),
                            "phase=fetch.retry"
                        );
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                }
                Err(e) => {
                    tracing::error!(
                        error = %e,
                        file_retry_count = attempt,
                        url = %file.url(),
                        checksum = %file.checksum,
                        size_bytes = file.size_bytes,
                        "phase=file.failed"
                    );
                    return Err(e);
                }
            }
        }
    }
}

/// Emit the periodic `phase=reconcile.status` log line.
///
/// The exact field set is pinned by `docs/specs/content-store.md#observability`
/// so operators tailing the log can identify which stage is the bottleneck:
/// `fetch_in_flight=.../limit` shows whether file-level concurrency is
/// saturated, the per-stage `*_mbps` columns compare network vs disk
/// throughput, and `aggregate_mbps` reports end-to-end progress.
#[allow(clippy::too_many_arguments)]
fn log_status(
    mode: DownloadMode,
    elapsed: std::time::Duration,
    to_fetch: usize,
    downloaded_count: usize,
    file_concurrency: usize,
    total_bytes: u64,
    bytes_done: u64,
    stats: &CycleStats,
    metrics: &DownloadMetrics,
) {
    let elapsed_secs = elapsed.as_secs_f64();
    let aggregate_mbps = if elapsed_secs > 0.0 {
        (bytes_done as f64) / 1_000_000.0 / elapsed_secs
    } else {
        0.0
    };
    let fetch_bytes = stats.fetch_bytes.load(Ordering::Relaxed);
    let verify_bytes = stats.verify_bytes.load(Ordering::Relaxed);
    let fetch_mbps = if elapsed_secs > 0.0 {
        (fetch_bytes as f64) / 1_000_000.0 / elapsed_secs
    } else {
        0.0
    };
    let verify_mbps = if elapsed_secs > 0.0 {
        (verify_bytes as f64) / 1_000_000.0 / elapsed_secs
    } else {
        0.0
    };
    let fetch_in_flight = metrics.fetch_in_flight();
    let verify_in_flight = metrics.verify_in_flight();
    tracing::info!(
        mode = mode.label(),
        elapsed_secs,
        remaining_files = to_fetch - downloaded_count,
        fetch_in_flight,
        fetch_limit = file_concurrency,
        fetch_mbps,
        verify_in_flight,
        verify_mbps,
        bytes_total = total_bytes,
        bytes_done,
        aggregate_mbps,
        "phase=reconcile.status"
    );
}

#[cfg(test)]
mod tests;
