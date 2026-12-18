#!/usr/bin/env bash
#
# Canonical bottleneck hunt: run brr under memtier load and capture a CPU
# profile, deterministically, from a single entry point.
#
# This script codifies what the `profile` skill used to do by hand: resolve the
# build environment, pick a CPU split, build, generate test data, start brr with
# the requested read-path toggles, drive one measured memtier point under perf,
# summarize, and clean up. Doing it in one script removes the run-to-run
# variance that came from re-deriving the commands each time.
#
# Everything is configured through BRR_PROFILE_* environment variables (see
# below) rather than flags, so callers — including scripts/profile-ab.sh — set
# a few vars and invoke the script with no arguments.
#
# ── Script configuration (BRR_PROFILE_*) ────────────────────────────────────
#   BRR_PROFILE_OUTPUT_DIR   Results dir (default: $HOME/brr-profile/run-<ts>)
#   BRR_PROFILE_SCRATCH_DIR  Fast local scratch root, ideally an NVMe mount;
#                            the data and target dirs default under it
#                            (default: /scratch)
#   BRR_PROFILE_DATA_DIR     SST test data dir (default: $SCRATCH/brr-bench)
#   BRR_PROFILE_TARGET_DIR   Cargo target dir (default: $SCRATCH/brr-target)
#   BRR_PROFILE_KEYS         Number of keys to generate/serve (default: 100000)
#   BRR_PROFILE_CONNECTIONS  memtier connections (default: 128)
#   BRR_PROFILE_PIPELINE     memtier pipeline depth (default: 10)
#   BRR_PROFILE_TEST_TIME    Measured seconds (default: 20)
#   BRR_PROFILE_WARMUP       Warmup seconds before measuring (default: 0)
#   BRR_PROFILE_PORT         brr server port (default: 6389)
#   BRR_PROFILE_SCENARIO     Result label (default: bottleneck-hunt)
#   BRR_PROFILE_BRR_CORES    taskset cpuset for brr (default: auto from the
#                            process's allowed CPU set, e.g. "1,2,3,4,5")
#   BRR_PROFILE_EXCLUDE_CORES cpus left out of the auto split, as a cpu list
#                            like "0" or "0,2-3" (default: 0; empty = none).
#                            For containerized development, where core 0
#                            often carries host IRQ/system load
#   BRR_PROFILE_MEMTIER_CORES taskset cpuset for memtier (default: auto)
#   BRR_PROFILE_BRR_BIN      Use this prebuilt brr binary; implies skip-build
#   BRR_PROFILE_SKIP_BUILD   1 = do not build (default: build if no BRR_BIN)
#   BRR_PROFILE_REGEN        1 = regenerate test data even if it exists
#   BRR_PROFILE_FOLD         1 = emit collapsed folded stacks for flamegraph diff
#   BRR_PROFILE_KEEP_BRR     1 = leave brr running after the hunt (no kill)
#   BRR_PROFILE_KERNEL_STACKS 1 = also sample kernel stacks (default; lowers
#                            perf_event_paranoid/kptr_restrict via sudo, restored
#                            on exit). 0 = user-space stacks only.
#
# Generated test data is always kept in BRR_PROFILE_DATA_DIR and reused across
# runs (regenerated only on BRR_PROFILE_REGEN=1 or a key-count change).
#
# ── brr server toggles (defaults shown; exported to the brr process) ─────────
#   BRR_DIRECT_IO=0          O_DIRECT SST reads when 1 (forces mmap off)
#   BRR_ENABLE_MMAP=1        mmap fast path for page-cache-resident blocks
#   BRR_SKIP_CHECKSUMS=1     skip SST checksum verification
#
# The defaults profile the buffered mmap fast path with checksums skipped.
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

log() { printf '[profile-brr] %s\n' "$1"; }
die() { printf '[profile-brr] ERROR: %s\n' "$1" >&2; exit 1; }

# ── Ensure the dev-shell environment ─────────────────────────────────────────
# perf, memtier_benchmark, inferno, and the cargo build env all come from the
# nix dev shell. Re-exec under `nix develop` so every downstream command —
# cargo included — uses the same pinned toolchain. This is the single point
# where the environment is resolved (no more hand-copied /nix/store paths) and
# it removes "ambient vs nix toolchain" as a source of run-to-run variance.
#
# The re-exec is skipped only when we are already inside a nix dev shell that
# has the full toolset (so it is not paid redundantly), or when we were already
# re-exec'd (BRR_PROFILE_IN_NIX). A bare ambient shell always re-execs, even if
# it happens to have cargo/perf, so the pinned toolchain is used.
tools_ready() {
    local t
    for t in cargo perf memtier_benchmark jq curl inferno-collapse-perf; do
        command -v "$t" >/dev/null 2>&1 || return 1
    done
}
if [[ -z "${BRR_PROFILE_IN_NIX:-}" ]]; then
    if [[ -n "${IN_NIX_SHELL:-}" ]] && tools_ready; then
        : # already inside a dev shell with the full toolchain
    elif command -v nix >/dev/null 2>&1 && [[ -f "$REPO_ROOT/flake.nix" ]]; then
        log "Entering 'nix develop' for a deterministic toolchain..."
        exec nix develop "$REPO_ROOT" -c env BRR_PROFILE_IN_NIX=1 bash "$0" "$@"
    elif ! tools_ready; then
        die "required tools not found and 'nix develop' unavailable. Run inside 'nix develop'."
    fi
fi

# ── Configuration ────────────────────────────────────────────────────────────
# Absolute, so derived dirs mean the same thing from any working directory.
SCRATCH_DIR="$(realpath -m "${BRR_PROFILE_SCRATCH_DIR:-/scratch}")"
DATA_DIR="${BRR_PROFILE_DATA_DIR:-$SCRATCH_DIR/brr-bench}"
export CARGO_TARGET_DIR="${BRR_PROFILE_TARGET_DIR:-$SCRATCH_DIR/brr-target}"
KEYS="${BRR_PROFILE_KEYS:-100000}"
CONNECTIONS="${BRR_PROFILE_CONNECTIONS:-128}"
PIPELINE="${BRR_PROFILE_PIPELINE:-10}"
TEST_TIME="${BRR_PROFILE_TEST_TIME:-20}"
WARMUP="${BRR_PROFILE_WARMUP:-0}"
PORT="${BRR_PROFILE_PORT:-6389}"
SCENARIO="${BRR_PROFILE_SCENARIO:-bottleneck-hunt}"
STATUS_URL="http://127.0.0.1:8080/startup"
STATUS_BASE_URL="http://127.0.0.1:8080"

# brr read-path toggles. Default to the buffered mmap fast path with checksum
# verification skipped — the configuration we profile by default. Any of these
# can be overridden from the environment. Exported so the brr child process
# (and the per-ref runs in profile-ab.sh) inherit them.
export BRR_DIRECT_IO="${BRR_DIRECT_IO:-0}"
export BRR_ENABLE_MMAP="${BRR_ENABLE_MMAP:-1}"
export BRR_SKIP_CHECKSUMS="${BRR_SKIP_CHECKSUMS:-1}"
# Binaries built before the moka block cache was removed (e.g. via
# BRR_PROFILE_BRR_BIN) still honor BRR_BLOCK_CACHE; pin it off so an
# inherited value cannot silently enable the cache.
export BRR_BLOCK_CACHE=0

TS="$(date +%Y%m%d-%H%M%S)"
OUTPUT_DIR="${BRR_PROFILE_OUTPUT_DIR:-$HOME/brr-profile/run-$TS}"

# ── CPU split ────────────────────────────────────────────────────────────────
# Pin brr and memtier to disjoint cores so the load generator does not steal
# cycles from the server under test. Default target: 5 cores for brr, 1 for
# memtier (needs >= 6 cores). Degrade deliberately on smaller hosts.
#
# Allocate from the CPUs this process is actually ALLOWED to run on, not from
# 0..nproc-1. Under a cgroup cpuset (common in containerized development) the
# allowed set need not start at 0, so `taskset -c 0` can fail with EINVAL.
# `nproc` returns the count of allowed CPUs but says nothing about their ids.
#
# BRR_PROFILE_EXCLUDE_CORES (default "0") is then removed from that set. In
# containerized development core 0 often carries the host's IRQ and system
# load, which shows up as scheduling noise in the measurement. Set it to an
# empty string to use every allowed CPU.
EXCLUDE_CORES="${BRR_PROFILE_EXCLUDE_CORES-0}"

# Expand a cpu list ("0-3,6") into the CPU_LIST array. Only used for the
# kernel-reported allowed set, which is bounded by the host's CPU count.
expand_cpu_list() {
    local part lo hi c
    local -a parts
    CPU_LIST=()
    IFS=',' read -ra parts <<<"$1"
    for part in "${parts[@]}"; do
        if [[ "$part" == *-* ]]; then
            lo="${part%-*}"; hi="${part#*-}"
            for ((c = lo; c <= hi; c++)); do CPU_LIST+=("$c"); done
        elif [[ -n "$part" ]]; then
            CPU_LIST+=("$part")
        fi
    done
}

# True if cpu $1 falls in cpu list $2. Checks ranges by their bounds instead
# of expanding them, so a user-supplied list like "0-1000000000" costs nothing.
cpu_in_list() {
    local part
    local -a parts
    IFS=',' read -ra parts <<<"$2"
    for part in "${parts[@]}"; do
        # Force base 10: bash arithmetic reads a leading 0 as octal.
        if [[ "$part" =~ ^([0-9]+)-([0-9]+)$ ]]; then
            (( 10#$1 >= 10#${BASH_REMATCH[1]} && 10#$1 <= 10#${BASH_REMATCH[2]} )) && return 0
        elif [[ "$part" =~ ^[0-9]+$ ]]; then
            (( 10#$1 == 10#$part )) && return 0
        fi
    done
    return 1
}

read_allowed_cpus() {
    local list c
    list="$(awk '/Cpus_allowed_list/{print $2}' /proc/self/status 2>/dev/null)"
    [[ -z "$list" ]] && list="$(taskset -cp $$ 2>/dev/null | sed 's/.*: *//')"
    local part
    local -a parts
    IFS=',' read -ra parts <<<"$EXCLUDE_CORES"
    for part in "${parts[@]}"; do
        [[ -z "$part" || "$part" =~ ^[0-9]+(-[0-9]+)?$ ]] ||
            log "WARNING: ignoring malformed BRR_PROFILE_EXCLUDE_CORES entry '$part'"
    done
    expand_cpu_list "$list"
    ALLOWED_CPUS=()
    for c in "${CPU_LIST[@]}"; do
        cpu_in_list "$c" "$EXCLUDE_CORES" || ALLOWED_CPUS+=("$c")
    done
    # brr and memtier each need a core of their own. If the exclusion leaves
    # fewer than two, ignore it rather than run both unpinned.
    if (( ${#ALLOWED_CPUS[@]} < 2 && ${#CPU_LIST[@]} >= 2 )); then
        log "WARNING: excluding '$EXCLUDE_CORES' from allowed CPUs '$list' leaves fewer than 2; ignoring the exclusion"
        ALLOWED_CPUS=("${CPU_LIST[@]}")
        EXCLUDE_CORES=""
    fi
    ALLOWED_LIST="$list"
}
join_by_comma() { local IFS=,; echo "$*"; }

if [[ -n "${BRR_PROFILE_BRR_CORES:-}" ]]; then
    BRR_CORES="$BRR_PROFILE_BRR_CORES"
    MEMTIER_CORES="${BRR_PROFILE_MEMTIER_CORES:-}"
    log "CPU split: brr=${BRR_CORES:-unpinned} memtier=${MEMTIER_CORES:-unpinned} (override)"
else
    read_allowed_cpus
    N=${#ALLOWED_CPUS[@]}
    if (( N >= 6 )); then
        # 5 cores for brr, 1 for memtier, the rest left as kernel/IRQ headroom.
        BRR_CORES="$(join_by_comma "${ALLOWED_CPUS[@]:0:5}")"
        MEMTIER_CORES="${ALLOWED_CPUS[5]}"
    elif (( N >= 2 )); then
        # All but the last allowed cpu for brr, the last for memtier.
        BRR_CORES="$(join_by_comma "${ALLOWED_CPUS[@]:0:N-1}")"
        MEMTIER_CORES="${ALLOWED_CPUS[N-1]}"
    else
        BRR_CORES=""; MEMTIER_CORES=""
    fi
    log "CPU split: brr=${BRR_CORES:-unpinned} memtier=${MEMTIER_CORES:-unpinned} (allowed: ${ALLOWED_LIST:-n/a}, excluded: ${EXCLUDE_CORES:-none}, $N cpus)"
fi

brr_taskset=(); memtier_taskset=()
[[ -n "$BRR_CORES" ]] && brr_taskset=(taskset -c "$BRR_CORES")
[[ -n "$MEMTIER_CORES" ]] && memtier_taskset=(taskset -c "$MEMTIER_CORES")

mkdir -p "$OUTPUT_DIR"
RESULTS_DIR="$OUTPUT_DIR/results"
mkdir -p "$RESULTS_DIR"

# ── Build ────────────────────────────────────────────────────────────────────
if [[ -n "${BRR_PROFILE_BRR_BIN:-}" ]]; then
    BRR_BIN="$BRR_PROFILE_BRR_BIN"
    [[ -x "$BRR_BIN" ]] || die "BRR_PROFILE_BRR_BIN not executable: $BRR_BIN"
    log "Using prebuilt brr binary: $BRR_BIN"
else
    BRR_BIN="$CARGO_TARGET_DIR/release/brr"
fi
TESTGEN_BIN="$CARGO_TARGET_DIR/release/brr-testgen"

if [[ "${BRR_PROFILE_SKIP_BUILD:-0}" != "1" && -z "${BRR_PROFILE_BRR_BIN:-}" ]]; then
    log "Building brr (release)..."
    cargo build --release --manifest-path "$REPO_ROOT/Cargo.toml" \
        -p brr-server --bin brr 2>&1 | tail -1
fi
[[ -x "$BRR_BIN" ]] || die "brr binary missing: $BRR_BIN (build failed?)"

# ── Test data ─────────────────────────────────────────────────────────────────
# Only build testgen if we actually need to generate data — A/B pre-generates a
# shared dataset, so a reused dataset must not trigger a build here.
#
# A reused dataset must match the requested key count: memtier drives
# --key-maximum=$KEYS, so serving a dataset generated with a different KEYS
# would request nonexistent keys (all misses) and silently produce meaningless
# numbers. A sentinel records the key count; a mismatch forces a regen.
MANIFEST="$DATA_DIR/manifests/bench.json"
KEYCOUNT_FILE="$DATA_DIR/.brr-profile-keycount"
if [[ "${BRR_PROFILE_REGEN:-0}" == "1" ]]; then
    rm -rf "$DATA_DIR"
elif [[ -f "$MANIFEST" && "$(cat "$KEYCOUNT_FILE" 2>/dev/null)" != "$KEYS" ]]; then
    log "Existing dataset key count != $KEYS (was: $(cat "$KEYCOUNT_FILE" 2>/dev/null || echo unknown)); regenerating"
    rm -rf "$DATA_DIR"
fi
if [[ ! -f "$MANIFEST" ]]; then
    if [[ ! -x "$TESTGEN_BIN" ]]; then
        log "Building brr-testgen (release)..."
        cargo build --release --manifest-path "$REPO_ROOT/Cargo.toml" \
            -p brr-testgen --bin brr-testgen 2>&1 | tail -1
    fi
    log "Generating test data: $KEYS keys -> $DATA_DIR"
    mkdir -p "$DATA_DIR"
    "$TESTGEN_BIN" -o "$DATA_DIR" -n bench -k "$KEYS" -s 1 \
        --seed 42 --value-format ycsb --table-layout unpartitioned \
        --skip-expected-data 2>&1 | tail -1
    echo "$KEYS" >"$KEYCOUNT_FILE"
else
    log "Reusing existing test data at $DATA_DIR ($KEYS keys)"
fi
[[ -f "$MANIFEST" ]] || die "manifest not found after generation: $MANIFEST"

# ── Kernel profiling (perf kernel stacks) ─────────────────────────────────────
# By default perf samples user-space stacks only: perf_event_paranoid=2 forbids
# kernel profiling and kptr_restrict=1 hides kernel symbols. Lower both for the
# run so samples include kernel frames (io_uring, syscalls, page-cache paths)
# with resolved symbols, then restore the originals on exit. Requires
# passwordless sudo; without it we warn and fall back to user-space-only stacks.
KERNEL_STACKS="${BRR_PROFILE_KERNEL_STACKS:-1}"
SYSCTL_PARANOID_ORIG=""
SYSCTL_KPTR_ORIG=""

restore_sysctls() {
    [[ -n "$SYSCTL_PARANOID_ORIG" ]] && \
        sudo -n sysctl -q -w "kernel.perf_event_paranoid=$SYSCTL_PARANOID_ORIG" 2>/dev/null || true
    [[ -n "$SYSCTL_KPTR_ORIG" ]] && \
        sudo -n sysctl -q -w "kernel.kptr_restrict=$SYSCTL_KPTR_ORIG" 2>/dev/null || true
    SYSCTL_PARANOID_ORIG=""
    SYSCTL_KPTR_ORIG=""
}

enable_kernel_profiling() {
    if [[ "$KERNEL_STACKS" != "1" ]]; then
        log "Kernel stacks disabled (BRR_PROFILE_KERNEL_STACKS=0); sampling user-space only"
        return
    fi
    local paranoid kptr
    paranoid="$(cat /proc/sys/kernel/perf_event_paranoid 2>/dev/null || echo 2)"
    kptr="$(cat /proc/sys/kernel/kptr_restrict 2>/dev/null || echo 1)"
    if (( paranoid <= 1 )) && (( kptr == 0 )); then
        log "Kernel profiling already permitted (perf_event_paranoid=$paranoid kptr_restrict=$kptr)"
        return
    fi
    if ! sudo -n true 2>/dev/null; then
        log "WARNING: kernel stacks need root and no passwordless sudo is available — sampling user-space only."
        log "         Enable manually: sudo sysctl -w kernel.perf_event_paranoid=1 kernel.kptr_restrict=0"
        return
    fi
    # Record originals only for the knobs we actually change, so restore is exact.
    (( paranoid > 1 )) && SYSCTL_PARANOID_ORIG="$paranoid"
    (( kptr != 0 )) && SYSCTL_KPTR_ORIG="$kptr"
    if sudo -n sysctl -q -w kernel.perf_event_paranoid=1 kernel.kptr_restrict=0 2>/dev/null; then
        log "Kernel profiling enabled (perf_event_paranoid=1, kptr_restrict=0; restored on exit)"
    else
        log "WARNING: failed to set sysctls for kernel profiling; sampling user-space only"
        SYSCTL_PARANOID_ORIG=""
        SYSCTL_KPTR_ORIG=""
    fi
}

cleanup() {
    restore_sysctls
    if [[ "${BRR_PROFILE_KEEP_BRR:-0}" != "1" && -n "${BRR_PID:-}" ]]; then
        kill "$BRR_PID" 2>/dev/null || true
        wait "$BRR_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

enable_kernel_profiling

# ── Start brr ──────────────────────────────────────────────────────────────────
log "Starting brr on 127.0.0.1:$PORT (DIRECT_IO=$BRR_DIRECT_IO MMAP=$BRR_ENABLE_MMAP SKIP_CHECKSUMS=$BRR_SKIP_CHECKSUMS)"
"${brr_taskset[@]}" "$BRR_BIN" serve-in-place "$MANIFEST" \
    --bind "127.0.0.1:$PORT" >"$OUTPUT_DIR/brr.log" 2>&1 &
BRR_PID=$!

"$SCRIPT_DIR/wait-for-brr.sh" --url "$STATUS_URL" --pid "$BRR_PID" --timeout 120

# ── Run the hunt ───────────────────────────────────────────────────────────────
if (( WARMUP > 0 )); then
    log "Warmup: ${WARMUP}s"
fi
log "Running bottleneck hunt: scenario=$SCENARIO c=$CONNECTIONS p=$PIPELINE t=${TEST_TIME}s"
"${memtier_taskset[@]}" "$SCRIPT_DIR/bottleneck-hunt.sh" \
    --host 127.0.0.1 --port "$PORT" \
    --status-base-url "$STATUS_BASE_URL" \
    --key-maximum "$KEYS" \
    --connections "$CONNECTIONS" --pipeline "$PIPELINE" \
    --test-time "$TEST_TIME" --warmup-time "$WARMUP" \
    --brr-pid "$BRR_PID" \
    --profile perf \
    --scenario "$SCENARIO" \
    --output-dir "$RESULTS_DIR"

# ── Optional: collapse perf stacks to folded format for flamegraph diffing ────
FOLDED_FILE=""
if [[ "${BRR_PROFILE_FOLD:-0}" == "1" ]]; then
    perf_script="$RESULTS_DIR/benchmark-${SCENARIO}-c${CONNECTIONS}-p${PIPELINE}-perf-script.txt"
    if [[ -f "$perf_script" ]]; then
        command -v inferno-collapse-perf >/dev/null 2>&1 \
            || die "inferno-collapse-perf not found (add 'inferno' to the dev shell)"
        FOLDED_FILE="$OUTPUT_DIR/${SCENARIO}.folded"
        inferno-collapse-perf "$perf_script" >"$FOLDED_FILE"
        log "Folded stacks: $FOLDED_FILE"
    else
        log "WARNING: perf script output missing, cannot fold: $perf_script"
    fi
fi

# ── Report ─────────────────────────────────────────────────────────────────────
SUMMARY="$RESULTS_DIR/benchmark-${SCENARIO}-c${CONNECTIONS}-p${PIPELINE}-hunt-summary.txt"
echo
echo "════════════════════════════════════════════════════════════════════"
echo " Profile results: $SCENARIO"
echo "════════════════════════════════════════════════════════════════════"
if [[ -f "$SUMMARY" ]]; then
    cat "$SUMMARY"
else
    log "WARNING: hunt summary not found: $SUMMARY"
fi
echo
log "Output dir: $OUTPUT_DIR"
[[ -n "$FOLDED_FILE" ]] && log "Folded stacks: $FOLDED_FILE"

# Emit machine-readable pointers for callers (profile-ab.sh parses these).
{
    echo "OUTPUT_DIR=$OUTPUT_DIR"
    echo "RESULTS_DIR=$RESULTS_DIR"
    echo "SUMMARY=$SUMMARY"
    echo "FOLDED=$FOLDED_FILE"
    echo "SUMMARY_JSON=$RESULTS_DIR/benchmark-${SCENARIO}-c${CONNECTIONS}-p${PIPELINE}.json"
} >"$OUTPUT_DIR/profile-manifest.env"
