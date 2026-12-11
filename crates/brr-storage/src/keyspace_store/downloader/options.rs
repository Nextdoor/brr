//! Operating mode and tunable knobs for the download pipeline.
//!
//! See `docs/specs/content-store.md#modes`. The mode selects file-level fetch
//! concurrency and intra-file range fanout.

use std::num::NonZeroU64;

/// Operating mode selected by the caller per reconciliation cycle.
///
/// Selects file-level fetch concurrency and intra-file range fanout.
/// The mode also selects the staging write strategy (buffered for
/// startup, `O_DIRECT` for steady state — see the spec's "Page Cache Isolation"
/// section).
#[derive(Debug, Clone, Copy)]
pub enum DownloadMode {
    /// Initial reconciliation. File-level fanout sized to keep the NIC busy.
    ///
    /// Buffered I/O is intentional here: there is no serving traffic to
    /// protect yet, so leaving the downloaded SST bytes resident warms the
    /// page cache for free instead of demoting bytes we just fetched.
    Startup,
    /// Steady-state reconciliation. File-level fanout reduced so serving
    /// workers are not crowded out.
    ///
    /// On Linux, staging files are opened with `O_DIRECT` (falling back to
    /// buffered if the filesystem rejects it) so a background update bypasses
    /// the page cache instead of evicting the warm pages the data plane is
    /// actively serving from.
    SteadyState,
}

impl DownloadMode {
    /// Human-readable label used in the `phase=reconcile.*` log lines.
    pub(crate) fn label(self) -> &'static str {
        match self {
            DownloadMode::Startup => "startup",
            DownloadMode::SteadyState => "steady-state",
        }
    }

    /// Whether downloads in this mode use `O_DIRECT` staging I/O (write and
    /// verify). Steady-state on Linux only: startup deliberately stays buffered
    /// to warm the cache, and `O_DIRECT` is a Linux feature. The actual open
    /// still falls back to buffered if the filesystem rejects `O_DIRECT`.
    pub(crate) fn wants_direct_io(self) -> bool {
        matches!(self, DownloadMode::SteadyState) && cfg!(target_os = "linux")
    }
}

/// Tunable knobs for the fetch/verify pipeline.
///
/// See `docs/specs/content-store.md#modes` and `StorageConfig` for the
/// operator-facing values. The spec pins only the *shape* of each dial;
/// these values position it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DownloadOptions {
    /// Maximum concurrent file fetches during [`DownloadMode::Startup`].
    pub startup_file_concurrency: usize,
    /// Maximum concurrent file fetches during [`DownloadMode::SteadyState`].
    pub steady_state_file_concurrency: usize,
    /// Byte-range size for intra-file fanout. Non-zero by type: a zero range
    /// would divide-by-zero when computing the range count, so it is rejected
    /// at config parse rather than clamped (see `StorageConfig`).
    pub range_size_bytes: NonZeroU64,
    /// Maximum concurrent byte ranges per file during startup; also the
    /// steady-state default when no override is set.
    pub intra_file_fanout: usize,
    /// Optional steady-state override for concurrent byte ranges per file.
    pub steady_state_intra_file_fanout: Option<usize>,
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            startup_file_concurrency: 32,
            steady_state_file_concurrency: 4,
            range_size_bytes: NonZeroU64::new(32 * 1024 * 1024).expect("32 MiB is nonzero"),
            intra_file_fanout: 16,
            steady_state_intra_file_fanout: None,
        }
    }
}

impl DownloadOptions {
    /// Intra-file range concurrency for `mode`, clamped to at least one.
    pub(crate) fn intra_file_fanout(&self, mode: DownloadMode) -> usize {
        match mode {
            DownloadMode::Startup => self.intra_file_fanout,
            DownloadMode::SteadyState => self
                .steady_state_intra_file_fanout
                .unwrap_or(self.intra_file_fanout),
        }
        .max(1)
    }

    /// File-level fetch concurrency for `mode`, clamped to at least one.
    pub(crate) fn file_concurrency(&self, mode: DownloadMode) -> usize {
        let raw = match mode {
            DownloadMode::Startup => self.startup_file_concurrency,
            DownloadMode::SteadyState => self.steady_state_file_concurrency,
        };
        raw.max(1)
    }
}
