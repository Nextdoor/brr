//! Shared helpers for reading cgroup pseudo-files.

use std::path::Path;

/// Read a cgroup pseudo-file and parse its trimmed contents as `T`.
///
/// Handles the common read → trim → parse pattern used across cgroup v1/v2
/// detection for both CPU and memory limits. Returns `None` if the file is
/// unreadable or the contents don't parse as `T` (e.g. the `"max"` sentinel
/// in cgroup v2 naturally fails to parse as a number).
pub(crate) fn read_cgroup_value<T: std::str::FromStr>(path: &Path) -> Option<T> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// The container's memory limit in bytes, or `None` when uncapped.
///
/// Tries cgroup v2 (`memory.max`) then v1 (`memory.limit_in_bytes`). An
/// implausibly large value means "no real cap" and reads as `None`, matching how
/// the block-cache autosizer interprets it.
pub(crate) fn memory_limit_bytes() -> Option<u64> {
    let limit: u64 = read_cgroup_value(Path::new("/sys/fs/cgroup/memory.max"))
        .or_else(|| read_cgroup_value(Path::new("/sys/fs/cgroup/memory/memory.limit_in_bytes")))?;
    (limit <= 1 << 62).then_some(limit)
}

/// Bytes currently charged to the container's memory cgroup, including page
/// cache.
pub(crate) fn memory_current_bytes() -> Option<u64> {
    read_cgroup_value(Path::new("/sys/fs/cgroup/memory.current"))
        .or_else(|| read_cgroup_value(Path::new("/sys/fs/cgroup/memory/memory.usage_in_bytes")))
}

/// Memory the container could allocate right now without forcing reclaim, or
/// `None` when there is no limit to measure against.
///
/// Page cache is charged to the cgroup, so this is genuinely free space rather
/// than free-plus-reclaimable: growing the cache by this much drives
/// `memory.current` to the limit. Callers should therefore spend only a fraction
/// of it — filling it exactly would trigger the reclaim they are trying to
/// avoid.
pub(crate) fn memory_headroom_bytes() -> Option<u64> {
    let limit = memory_limit_bytes()?;
    let current = memory_current_bytes()?;
    Some(limit.saturating_sub(current))
}
