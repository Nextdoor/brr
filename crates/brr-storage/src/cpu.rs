//! CPU topology and cgroup limit detection.
//!
//! Provides:
//! - Cgroup CPU quota detection (v1/v2) for default concurrency sizing.
//! - CPU affinity queries and pinning for thread-per-core isolation.

use std::path::Path;

use crate::cgroup::read_cgroup_value;

/// Detected CPU core limit with provenance.
#[derive(Debug, Clone, Copy)]
pub struct CpuLimit {
    /// Integer CPU core count derived from cgroup quota/period.
    pub cores: usize,
    /// Which cgroup interface provided the limit.
    pub source: CpuSource,
}

/// Source of the detected CPU limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CpuSource {
    /// cgroup v2 (`cpu.max`).
    CgroupV2,
    /// cgroup v1 (`cpu.cfs_quota_us` + `cpu.cfs_period_us`).
    CgroupV1,
}

impl std::fmt::Display for CpuSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CpuSource::CgroupV2 => write!(f, "cgroup v2"),
            CpuSource::CgroupV1 => write!(f, "cgroup v1"),
        }
    }
}

/// Detect the container CPU limit from cgroup pseudo-files.
///
/// Checks cgroup v2 first, then falls back to v1. Returns `None` if no quota
/// limit is detected (bare metal, unlimited cgroup, or files unreadable).
pub fn detect_cpu_limit() -> Option<CpuLimit> {
    detect_cpu_limit_from_paths(
        Path::new("/sys/fs/cgroup/cpu.max"),
        Path::new("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"),
        Path::new("/sys/fs/cgroup/cpu/cpu.cfs_period_us"),
    )
}

/// Get effective CPU cores for default sizing.
///
/// Resolution order:
/// 1. Cgroup CPU quota (`cpu.max` / `cpu.cfs_quota_us`) when set.
/// 2. Cgroup cpuset size — covers the K8s static CPU manager case where
///    CFS quota is disabled but the pod still has an exclusive cpuset.
/// 3. `std::thread::available_parallelism()` as a last resort.
///
/// Step 2 reads the cpuset directly rather than going through
/// [`available_cpus`], so the answer reflects the pod's CPU budget rather
/// than the calling thread's affinity. This matters because
/// `effective_cpu_cores` may be invoked from control-plane runtime workers
/// that have already been pinned to a single core; both `available_cpus` and
/// `available_parallelism` would otherwise return 1.
pub fn effective_cpu_cores() -> usize {
    first_known_cores(detect_cpu_limit(), cpuset_cores, default_parallelism_cores)
}

/// Resolution order of [`effective_cpu_cores`], with its sources passed in.
fn first_known_cores(
    quota: Option<CpuLimit>,
    cpuset: impl FnOnce() -> Option<usize>,
    parallelism: impl FnOnce() -> usize,
) -> usize {
    quota
        .map(|limit| limit.cores)
        .or_else(cpuset)
        .unwrap_or_else(parallelism)
}

/// Read the pod's cpuset size without applying the calling thread's CPU
/// affinity. Returns `None` if no cgroup cpuset file is readable.
fn cpuset_cores() -> Option<usize> {
    cpuset_cores_from(
        Path::new("/sys/fs/cgroup/cpuset.cpus.effective"),
        Path::new("/sys/fs/cgroup/cpuset/cpuset.cpus"),
    )
}

fn cpuset_cores_from(v2_path: &Path, v1_path: &Path) -> Option<usize> {
    read_cpuset(v2_path)
        .or_else(|| read_cpuset(v1_path))
        .map(|cpus| cpus.len())
}

/// Default core count from host parallelism.
fn default_parallelism_cores() -> usize {
    std::thread::available_parallelism().map_or(8, std::num::NonZeroUsize::get)
}

/// Testable core: reads cgroup files from the given paths.
pub(crate) fn detect_cpu_limit_from_paths(
    v2_path: &Path,
    v1_quota_path: &Path,
    v1_period_path: &Path,
) -> Option<CpuLimit> {
    // Try cgroup v2 first.
    if let Some(limit) = read_cgroup_v2(v2_path) {
        return Some(limit);
    }

    // Fall back to cgroup v1.
    read_cgroup_v1(v1_quota_path, v1_period_path)
}

fn read_cgroup_v2(path: &Path) -> Option<CpuLimit> {
    let content = std::fs::read_to_string(path).ok()?;
    let mut parts = content.split_whitespace();
    let quota_str = parts.next()?;
    let period_str = parts.next()?;

    // "max" means unlimited.
    if quota_str == "max" {
        return None;
    }

    let quota: u64 = quota_str.parse().ok()?;
    let period: u64 = period_str.parse().ok()?;
    if quota == 0 || period == 0 {
        return None;
    }

    Some(CpuLimit {
        cores: ((quota / period) as usize).max(1),
        source: CpuSource::CgroupV2,
    })
}

fn read_cgroup_v1(quota_path: &Path, period_path: &Path) -> Option<CpuLimit> {
    let quota: i64 = read_cgroup_value(quota_path)?;
    let period: i64 = read_cgroup_value(period_path)?;

    // -1 means unlimited; the kernel accepts no zero.
    if quota <= 0 || period <= 0 {
        return None;
    }

    Some(CpuLimit {
        cores: ((quota / period) as usize).max(1),
        source: CpuSource::CgroupV1,
    })
}

// ============================================================================
// CPU affinity
// ============================================================================

/// Get the list of CPU IDs available to this process.
///
/// Intersects the kernel affinity mask (`sched_getaffinity`) with the cgroup
/// cpuset (v2 `cpuset.cpus.effective`, v1 `cpuset/cpuset.cpus`) so that
/// non-contiguous cpusets assigned by container runtimes are respected even
/// when `sched_getaffinity` returns the host-wide mask.
///
/// Returns an empty `Vec` if no CPU information can be obtained.
#[cfg(target_os = "linux")]
pub fn available_cpus() -> Vec<usize> {
    available_cpus_from(
        affinity_cpus(),
        Path::new("/sys/fs/cgroup/cpuset.cpus.effective"),
        Path::new("/sys/fs/cgroup/cpuset/cpuset.cpus"),
    )
}

#[cfg(not(target_os = "linux"))]
pub fn available_cpus() -> Vec<usize> {
    Vec::new()
}

/// Testable core: combine affinity and cgroup cpuset sources.
fn available_cpus_from(
    affinity: Vec<usize>,
    v2_cpuset_path: &Path,
    v1_cpuset_path: &Path,
) -> Vec<usize> {
    let cgroup_cpus = read_cpuset(v2_cpuset_path).or_else(|| read_cpuset(v1_cpuset_path));

    match (affinity.is_empty(), cgroup_cpus) {
        // Both available: intersect to get the true usable set.
        (false, Some(cg)) => {
            let cg_set: std::collections::HashSet<usize> = cg.into_iter().collect();
            affinity
                .into_iter()
                .filter(|c| cg_set.contains(c))
                .collect()
        }
        // Only affinity available.
        (false, None) => affinity,
        // Only cgroup cpuset available.
        (true, Some(cg)) => cg,
        // Nothing available.
        (true, None) => Vec::new(),
    }
}

/// CPU IDs from `sched_getaffinity(2)`.
#[cfg(target_os = "linux")]
fn affinity_cpus() -> Vec<usize> {
    use rustix::thread::{sched_getaffinity, CpuSet};

    // `None` targets the calling thread (pid 0).
    let cpus_in = |set: CpuSet| {
        (0..CpuSet::MAX_CPU)
            .filter(|&cpu| set.is_set(cpu))
            .collect()
    };
    sched_getaffinity(None).map(cpus_in).unwrap_or_default()
}

#[cfg(not(target_os = "linux"))]
fn affinity_cpus() -> Vec<usize> {
    Vec::new()
}

/// Read a cgroup cpuset file and parse its contents into a sorted list of CPU
/// IDs.
///
/// Cpuset files use Linux list notation: `0-3,5,7-9`.
fn read_cpuset(path: &Path) -> Option<Vec<usize>> {
    let content = std::fs::read_to_string(path).ok()?;
    let trimmed = content.trim();
    let result = parse_cpuset(trimmed);
    if result.is_none() && !trimmed.is_empty() {
        tracing::warn!(
            "failed to parse cpuset from {}: {:?}",
            path.display(),
            trimmed
        );
    }
    result
}

/// Parse a Linux cpuset-format string into a sorted, deduplicated list of CPU
/// IDs.
///
/// Accepts comma-separated elements where each element is a single number
/// (`5`) or an inclusive range (`2-7`). Returns `None` on parse errors or
/// empty input.
pub(crate) fn parse_cpuset(s: &str) -> Option<Vec<usize>> {
    if s.is_empty() {
        return None;
    }
    let mut cpus = Vec::new();
    for part in s.split(',') {
        let part = part.trim();
        if part.is_empty() {
            return None;
        }
        if let Some((lo, hi)) = part.split_once('-') {
            let lo: usize = lo.trim().parse().ok()?;
            let hi: usize = hi.trim().parse().ok()?;
            if lo > hi || hi - lo > 4096 {
                return None;
            }
            cpus.extend(lo..=hi);
        } else {
            cpus.push(part.parse().ok()?);
        }
    }
    cpus.sort_unstable();
    cpus.dedup();
    Some(cpus)
}

/// Pin the calling thread to a specific CPU core.
///
/// Returns `true` on success.
#[cfg(target_os = "linux")]
pub fn pin_to_cpu(cpu: usize) -> bool {
    use rustix::thread::{sched_setaffinity, CpuSet};

    let mut set = CpuSet::new();
    set.set(cpu);
    // `None` targets the calling thread (pid 0).
    sched_setaffinity(None, &set).is_ok()
}

#[cfg(not(target_os = "linux"))]
pub fn pin_to_cpu(_cpu: usize) -> bool {
    false
}

/// Pin a specific thread (by kernel TID) to `cpu`.
///
/// Unlike [`pin_to_cpu`], this can target any thread in the process, not just
/// the caller. Used to re-pin control-plane runtime threads after the
/// initial-reconcile burst.
///
/// Returns `true` on success.
#[cfg(target_os = "linux")]
pub fn pin_tid_to_cpu(tid: libc::pid_t, cpu: usize) -> bool {
    use rustix::process::Pid;
    use rustix::thread::{sched_setaffinity, CpuSet};

    let Some(pid) = Pid::from_raw(tid) else {
        return false;
    };
    let mut set = CpuSet::new();
    set.set(cpu);
    sched_setaffinity(Some(pid), &set).is_ok()
}

#[cfg(not(target_os = "linux"))]
pub fn pin_tid_to_cpu(_tid: libc::pid_t, _cpu: usize) -> bool {
    false
}

/// Enumerate every thread (TID) currently belonging to this process.
///
/// Reads `/proc/self/task/`, which the kernel maintains as the authoritative
/// list of in-process threads. Used by the control-plane lazy-pinning
/// transition to pin every existing thread at the moment of the transition;
/// late-arriving threads self-pin via their `on_thread_start` hook.
///
/// Returns an empty `Vec` if `/proc` is unavailable.
#[cfg(target_os = "linux")]
pub fn current_process_tids() -> Vec<libc::pid_t> {
    std::fs::read_dir("/proc/self/task")
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse().ok())
        .collect()
}

#[cfg(not(target_os = "linux"))]
pub fn current_process_tids() -> Vec<libc::pid_t> {
    Vec::new()
}

#[cfg(test)]
mod tests;
