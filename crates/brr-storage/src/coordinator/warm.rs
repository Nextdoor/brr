//! Post-GC page-cache warming for newly-activated keyspace versions.
//!
//! # Why this exists
//!
//! Steady-state downloads write and verify with `O_DIRECT`, so a freshly
//! downloaded SST is never page-cache-resident. The serving path then opens its
//! descriptors `FADV_RANDOM` and its mappings `MADV_RANDOM`, disabling readahead,
//! so the cache never fills in beyond the exact blocks traffic happens to touch.
//! The consequence is that a version swap on an actively-served keyspace moves
//! reads onto cold files and the cache hit rate drops until the working set
//! faults back in one block at a time.
//!
//! # Why *after* GC
//!
//! Warming before the swap would need headroom equal to the update, because the
//! outgoing version is still resident, mapped, and serving. Garbage collection
//! runs only after every data-plane worker has acked the refresh and dropped its
//! handles, so the unlink releases the outgoing version's cached pages — a hole
//! opens. Warming into that hole keeps total occupancy flat instead of
//! overshooting, which matters because the failure mode is not a full cache but a
//! *churning* one: sustained reclaim widens the window between the serving path's
//! residency probe and its memcpy, turning cheap asynchronous misses into major
//! faults that stall the event loop.
//!
//! # Shape of the pass
//!
//! The budget is measured, not configured: [`GcOutcome::removed_resident_bytes`]
//! is how much page cache the GC actually released. That single number is both
//! the size of the hole and the gate — a keyspace whose outgoing version was not
//! resident either was not being served from cache or is on a node too tight to
//! hold it, and in both cases warming is the wrong move.
//!
//! Warming itself is paced `posix_fadvise(WILLNEED)`. The hint is advisory and
//! asynchronous: the kernel queues readahead and may drop it under pressure,
//! which makes it self-throttling in exactly the situation where a blocking read
//! would force an allocation. It also means "advised" is not "resident", so the
//! metric is named accordingly.

use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use brr_metrics::storage::{KeyspaceWarmMetrics, WarmSkipReason};
use brr_sstfile::pagecache::CacheStat;
use tokio::sync::{watch, Semaphore};
use tracing::{debug, info};

/// Bytes advised per `posix_fadvise` call.
///
/// Linux caps forced readahead at max(bdi->io_pages, ra->ra_pages). On our
/// NVMe/XFS setup, 256 KiB is the largest page-aligned hint that is fully
/// populated after SEQUENTIAL. Larger hints still advance the offset and spend
/// the budget, but leave cold gaps: the old 8 MiB chunks populated only 256 KiB
/// each. Keep the pacing/advance quantum within that measured limit; hints
/// remain best-effort on other device configurations and under memory pressure.
const CHUNK_BYTES: u64 = 256 * 1024;

/// Everything a warm pass needs, resolved before it is spawned.
///
/// Built on the coordinator's thread so the spawned task owns plain data and
/// borrows nothing from the reconciliation plan.
pub(super) struct WarmRequest {
    pub keyspace: String,
    /// Store paths and sizes of the newly-activated version, in manifest order.
    pub files: Vec<(PathBuf, u64)>,
    /// Page-cache bytes GC released — the ceiling for this pass.
    pub budget_bytes: u64,
    /// Global byte-rate ceiling shared by every keyspace's pass.
    pub rate_bytes_per_sec: u64,
    pub metrics: KeyspaceWarmMetrics,
}

/// What a warm pass actually did.
///
/// Returned so the behaviour is assertable without reading back write-only
/// metric handles; the production spawn site discards it, having already logged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct WarmSummary {
    /// Bytes handed to `posix_fadvise(WILLNEED)`.
    pub advised_bytes: u64,
    /// Files successfully opened and examined.
    pub files_touched: usize,
    /// Files that had at least one non-resident chunk advised. Lower than
    /// `files_touched` when part of the version was carried over from the
    /// previous one and is still cache-warm.
    pub files_warmed: usize,
    /// Whether the pass stopped for shutdown rather than finishing its budget.
    pub stopped_for_shutdown: bool,
}

/// Reports the page-cache residency of `[offset, offset + len)` of an open file,
/// or `None` when it cannot be measured. A parameter of the pass so tests do not
/// depend on whether the host's filesystem reports residency.
type ResidencyProbe = dyn Fn(&Path, &std::fs::File, u64, u64) -> Option<CacheStat> + Send + Sync;

/// Run one paced warm pass, honouring the global gate and the shutdown signal.
///
/// Acquires `gate` first, so concurrent passes serialize and the configured rate
/// stays a global ceiling rather than a per-keyspace one. Returns without warming
/// if shutdown arrives while queued.
pub(super) async fn run(
    request: WarmRequest,
    gate: Arc<Semaphore>,
    shutdown_rx: Option<watch::Receiver<bool>>,
) -> WarmSummary {
    let probe = |_: &Path, file: &std::fs::File, offset, len| {
        brr_sstfile::pagecache::cachestat_pages(file.as_raw_fd(), offset, len)
    };
    run_with_probe(request, gate, shutdown_rx, Arc::new(probe)).await
}

async fn run_with_probe(
    request: WarmRequest,
    gate: Arc<Semaphore>,
    mut shutdown_rx: Option<watch::Receiver<bool>>,
    residency: Arc<ResidencyProbe>,
) -> WarmSummary {
    let WarmRequest {
        keyspace,
        files,
        budget_bytes,
        rate_bytes_per_sec,
        metrics,
    } = request;

    let _permit = match gate.acquire().await {
        Ok(permit) => permit,
        // The semaphore is only closed on teardown.
        Err(_) => {
            metrics.record_skip(WarmSkipReason::Shutdown);
            return WarmSummary {
                stopped_for_shutdown: true,
                ..WarmSummary::default()
            };
        }
    };

    if is_shutting_down(&shutdown_rx) {
        metrics.record_skip(WarmSkipReason::Shutdown);
        return WarmSummary {
            stopped_for_shutdown: true,
            ..WarmSummary::default()
        };
    }

    metrics.set_budget(budget_bytes);
    let started = Instant::now();
    let mut remaining = budget_bytes;
    let mut advised_total = 0u64;
    let mut files_touched = 0usize;
    let mut files_warmed = 0usize;
    let mut stopped_for_shutdown = false;

    info!(
        keyspace,
        budget_bytes,
        rate_bytes_per_sec,
        files = files.len(),
        "phase=warm.start warming newly-activated version into the page cache freed by GC"
    );

    'outer: for (path, size) in files {
        if remaining == 0 {
            break;
        }
        // Open on the blocking pool: a cold dentry cache can make open() itself
        // block. A file that has already been replaced by a newer version is
        // simply skipped — warming is best-effort.
        let opened = tokio::task::spawn_blocking({
            let path = path.clone();
            move || std::fs::File::open(&path)
        })
        .await;
        let file = match opened {
            Ok(Ok(file)) => Arc::new(file),
            Ok(Err(e)) => {
                debug!(path = %path.display(), error = %e, "phase=warm.skip_file cannot open");
                continue;
            }
            Err(e) => {
                debug!(path = %path.display(), error = %e, "phase=warm.skip_file open task failed");
                continue;
            }
        };
        files_touched += 1;

        // Widen this descriptor's readahead window once per file. Affects only
        // our own descriptor, never the serving path's FADV_RANDOM one.
        {
            let file = Arc::clone(&file);
            let path = path.clone();
            let _ = tokio::task::spawn_blocking(move || {
                brr_sstfile::pagecache::advise_sequential(&file, &path);
            })
            .await;
        }

        let mut offset = 0u64;
        let mut advised_this_file = false;
        while offset < size && remaining > 0 {
            if is_shutting_down(&shutdown_rx) {
                metrics.record_skip(WarmSkipReason::Shutdown);
                stopped_for_shutdown = true;
                break 'outer;
            }
            let len = CHUNK_BYTES.min(size - offset).min(remaining);

            // Skip chunks that are already resident, and — crucially — do not
            // charge them against the budget.
            //
            // The version we are warming is not all new: the content store
            // deduplicates by SHA-256, so files carried over from the previous
            // version were never garbage-collected and are still cache-warm.
            // They are also not part of the hole the budget measures. Charging
            // for them would let a handful of already-resident files at the
            // front of the manifest consume the entire budget, leaving the
            // genuinely cold new files untouched — exactly the problem this
            // pass exists to fix. Probing is cheap relative to the readahead it
            // avoids (a few microseconds per chunk).
            let probe = {
                let file = Arc::clone(&file);
                let path = path.clone();
                let residency = Arc::clone(&residency);
                tokio::task::spawn_blocking(move || residency(&path, &file, offset, len)).await
            };
            if let Ok(Some(stat)) = probe {
                if stat.fully_resident() {
                    offset += len;
                    continue;
                }
            }

            let advised = tokio::task::spawn_blocking({
                let file = Arc::clone(&file);
                let path = path.clone();
                move || {
                    brr_sstfile::pagecache::advise_willneed(&file, offset, len, &path);
                    len
                }
            })
            .await;
            let advised = match advised {
                Ok(len) => len,
                Err(e) => {
                    debug!(path = %path.display(), error = %e, "phase=warm.skip_file advise task failed");
                    break;
                }
            };

            metrics.record_advised(advised);
            advised_total += advised;
            offset += advised;
            remaining -= advised;
            if !advised_this_file {
                advised_this_file = true;
                files_warmed += 1;
            }

            // Pace to the byte-rate ceiling. Sleeping *after* each chunk means
            // the first chunk goes out immediately, so a small budget completes
            // without an artificial delay.
            if remaining > 0 {
                let pause = pace_delay(advised, rate_bytes_per_sec);
                if sleep_or_shutdown(pause, &mut shutdown_rx).await {
                    metrics.record_skip(WarmSkipReason::Shutdown);
                    stopped_for_shutdown = true;
                    break 'outer;
                }
            }
        }
    }

    let elapsed = started.elapsed();
    metrics.record_duration(elapsed.as_secs_f64());
    info!(
        keyspace,
        advised_bytes = advised_total,
        budget_bytes,
        files_touched,
        files_warmed,
        elapsed_secs = elapsed.as_secs_f64(),
        stopped_for_shutdown,
        "phase=warm.done"
    );

    WarmSummary {
        advised_bytes: advised_total,
        files_touched,
        files_warmed,
        stopped_for_shutdown,
    }
}

/// How long to wait after advising `bytes` to hold the average at
/// `rate_bytes_per_sec`.
fn pace_delay(bytes: u64, rate_bytes_per_sec: u64) -> std::time::Duration {
    if rate_bytes_per_sec == 0 {
        return std::time::Duration::ZERO;
    }
    std::time::Duration::from_secs_f64(bytes as f64 / rate_bytes_per_sec as f64)
}

fn is_shutting_down(rx: &Option<watch::Receiver<bool>>) -> bool {
    rx.as_ref().is_some_and(|rx| *rx.borrow())
}

/// Sleep for `pause`, returning `true` if shutdown arrived first.
async fn sleep_or_shutdown(
    pause: std::time::Duration,
    shutdown_rx: &mut Option<watch::Receiver<bool>>,
) -> bool {
    match shutdown_rx {
        Some(rx) => {
            tokio::select! {
                _ = tokio::time::sleep(pause) => false,
                changed = rx.changed() => changed.is_err() || *rx.borrow(),
            }
        }
        None => {
            tokio::time::sleep(pause).await;
            false
        }
    }
}

#[cfg(test)]
mod tests;
