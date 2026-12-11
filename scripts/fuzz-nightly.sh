#!/usr/bin/env bash
# Run a single fuzz target as a long session over its durable corpus.
#
# The corpus is the only durable state, and it lives outside this script: the
# workflow restores it into crates/<crate>/fuzz/corpus/<target> beforehand
# (scripts/fuzz-corpus-fetch.sh, from the previous night's artifact) and
# uploads the directory as the next artifact afterwards. This script only grows
# and minimizes it in place. A run that dies mid-flight (e.g. a spot reclaim)
# uploads nothing, so the next night resumes from the last good corpus and the
# interruption costs only that night's growth for this target.
#
# Within a single target we run libFuzzer in -jobs/-workers mode (one worker
# per core) to saturate the runner. We deliberately avoid -fork: fork mode is
# upstream-experimental and crashes reproducibly under AddressSanitizer in its
# parent-side corpus merge (negative-size-param in RunOneMergeJob,
# FuzzerFork.cpp), independent of the code under test — every target across
# every crate hit the identical crash. -jobs/-workers instead re-execs
# independent single-process fuzzers that share the corpus dir, so coverage
# still propagates between them. A worker that hits a crash/OOM/timeout writes
# its reproducer to the artifacts dir and exits non-zero; the sibling workers
# keep fuzzing out the time budget. We detect findings after the run by
# inspecting the artifacts dir; we also fail if the fuzzer exited non-zero with
# no findings (a broken build/startup must not pass as a green no-op). After the
# run we `cargo fuzz cmin` the corpus to keep the durable copy from growing
# without bound — restore time on the short gating CI job scales with its size.
#
# Usage:
#   scripts/fuzz-nightly.sh <crate> <target> <dict> <duration_seconds> <input_timeout_seconds>
set -euo pipefail

crate="${1:?crate}"
target="${2:?target}"
dict="${3:?dict basename, relative to the fuzz/ dir of the crate}"
duration="${4:?duration in seconds}"
input_timeout="${5:?per-input timeout in seconds}"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fuzzdir="${root}/crates/${crate}/fuzz"
corpus="${fuzzdir}/corpus/${target}"
seeds="${fuzzdir}/seeds/${target}"
artifacts="${fuzzdir}/artifacts/${target}"
mkdir -p "$corpus" "$seeds" "$artifacts"

# --- run -----------------------------------------------------------------
ncpu="$(nproc)"

# libFuzzer's -rss_limit_mb watches *total process RSS*, but under
# AddressSanitizer (cargo-fuzz's default) that RSS only ratchets up: the ASan
# allocator holds freed pages rather than returning them to the OS, so at tens
# of thousands of exec/s a long run's RSS climbs monotonically no matter what
# the code under test does. That is not a leak (LeakSanitizer is clean at exit)
# and not a single bad input (every reproducer replays in 0 ms well under the
# limit) — but it eventually crosses any fixed ceiling, and libFuzzer then
# reports a spurious OOM against whatever unit its poller caught (often the
# empty input). This false-flagged resp_parse/resp_roundtrip/resp3_roundtrip
# even after the parser's per-input allocation was bounded (PR #869) — the cap
# made no measurable difference to the cumulative climb.
#
# So disable the cumulative-RSS check (rss_limit_mb=0) and instead bound a
# *single* allocation via -malloc_limit_mb: one allocation past that is a
# genuine finding (the untrusted-length-header attack class), while benign
# ratcheting no longer fails the run. ASAN_OPTIONS release-to-os returns freed
# pages so total RSS stays well within the 64GB runner across all workers; we
# leave the quarantine at its default so use-after-free detection is unaffected.
rss_limit_mb="${RSS_LIMIT_MB:-0}"
malloc_limit_mb="${MALLOC_LIMIT_MB:-2048}"
export ASAN_OPTIONS="allocator_release_to_os_interval_ms=0${ASAN_OPTIONS:+:${ASAN_OPTIONS}}"

# Without an explicit -timeout, libFuzzer only flags an input as a hang after
# 1200 s (its default), so an accidentally-quadratic input would stall a worker
# for 20 minutes per unit instead of surfacing as a finding. The caller passes a
# per-input budget with orders of magnitude of headroom over a legitimate unit
# (parser targets execute one in microseconds; targets that do real I/O per
# iteration get a larger budget), so a trip is a genuine slow-input finding: the
# worker writes a timeout-* reproducer to the artifacts dir and it is reported
# through the same findings path as a crash.

echo "Fuzzing ${crate}/${target} for ${duration}s with -jobs=${ncpu} -workers=${ncpu} (rss_limit=${rss_limit_mb}, malloc_limit=${malloc_limit_mb}MB/proc, timeout=${input_timeout}s/input)"

# Capture the fuzzer's exit code instead of discarding it. -jobs==-workers==ncpu
# runs exactly one timed round of ncpu concurrent single-process fuzzers (a
# higher -jobs would start extra rounds and blow the time budget, since
# -max_total_time bounds each process). libFuzzer's worker driver flags the run
# as failed if any worker exits non-zero, and a worker that finds a crash writes
# its reproducer to the artifacts dir before exiting. So a non-zero exit with no
# artifact means the run itself broke — bad build, missing dict, libFuzzer
# startup error — which must not be reported as a green no-op; a non-zero exit
# *with* an artifact is a real finding (handled via the artifacts dir below).
run_rc=0
(
  cd "${root}/crates/${crate}"
  cargo fuzz run "$target" "$corpus" "$seeds" -- \
    -dict="${fuzzdir}/${dict}" \
    -jobs="$ncpu" \
    -workers="$ncpu" \
    -rss_limit_mb="$rss_limit_mb" \
    -malloc_limit_mb="$malloc_limit_mb" \
    -timeout="$input_timeout" \
    -max_total_time="$duration" \
    -print_final_stats=1
) || run_rc=$?

# --- minimize ------------------------------------------------------------
# Bound corpus growth: cmin recomputes a coverage-preserving minimal set in
# place. If it fails we keep (and the workflow uploads) the un-minimized corpus
# rather than lose this run's growth.
echo "::group::Minimize corpus for ${target}"
if ( cd "${root}/crates/${crate}" && cargo fuzz cmin "$target" "$corpus" ); then
  echo "Corpus after cmin: $(find "$corpus" -type f | wc -l) files"
else
  echo "::warning::cargo fuzz cmin failed for ${target}; keeping un-minimized corpus"
fi
echo "::endgroup::"

# --- report --------------------------------------------------------------
# The runner is ephemeral, so anything in the artifacts dir is a fresh find
# from this run — a worker that crashed wrote its reproducer there before
# exiting non-zero. Surface it now.
crash_count="$(find "$artifacts" -type f | wc -l)"
echo "Corpus after run: $(find "$corpus" -type f | wc -l) files; new findings: ${crash_count}"
if [[ "$crash_count" -gt 0 ]]; then
  echo "::error::Fuzz target ${crate}/${target} produced ${crash_count} finding(s); reproducers in the run's fuzz-crashes-${target} artifact"
  find "$artifacts" -type f -printf '  %f\n'
  exit 1
fi
if [[ "$run_rc" -ne 0 ]]; then
  echo "::error::cargo fuzz run for ${crate}/${target} exited ${run_rc} with no findings — treating as a broken run (build/startup/OOM), not a clean pass"
  exit 1
fi
echo "Fuzz target ${crate}/${target} completed cleanly."
