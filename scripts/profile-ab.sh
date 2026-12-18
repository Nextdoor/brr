#!/usr/bin/env bash
#
# A/B profile two git refs and produce a differential flamegraph + summary.
#
# Builds brr from each of two refs (in isolated git worktrees), runs the
# identical memtier load against the identical dataset for each — sequentially,
# on the same pinned cores, so the comparison is fair — then diffs the CPU
# profiles into:
#   - diff.svg          differential flamegraph (red = hotter in HEAD)
#   - <base>.svg        flamegraph for the base ref
#   - <head>.svg        flamegraph for the head ref
#   - summary.txt       throughput / latency deltas + hotspot shift table
#
# Everything is configured through BRR_PROFILE_* environment variables. The
# load knobs are shared with scripts/profile-brr.sh (KEYS, CONNECTIONS,
# PIPELINE, TEST_TIME, WARMUP, PORT, *_CORES) and brr's own read-path toggles
# (BRR_DIRECT_IO / BRR_ENABLE_MMAP / BRR_SKIP_CHECKSUMS) pass straight through to
# both server processes.
#
# A/B-specific vars:
#   BRR_PROFILE_BASE         Baseline git ref (default: origin/main, else main)
#   BRR_PROFILE_HEAD         Candidate git ref (default: current HEAD)
#   BRR_PROFILE_OUTPUT_DIR   Results dir (default: $HOME/brr-profile/ab-<ts>)
#   BRR_PROFILE_SCRATCH_DIR  Fast local scratch root, ideally an NVMe mount
#                            (default: /scratch)
#   BRR_PROFILE_DATA_DIR     Shared dataset dir (default: $SCRATCH/brr-ab-data)
#   BRR_PROFILE_WORKTREE_DIR Worktree/target root (default: $SCRATCH/brr-ab)
#   BRR_PROFILE_KEEP_WORKTREES 1 = keep worktrees + per-ref target dirs
#
# Note: worktrees check out committed refs; uncommitted working-tree changes are
# NOT included. Commit (or stash-onto-a-ref) before comparing.
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

log() { printf '[profile-ab] %s\n' "$1"; }
die() { printf '[profile-ab] ERROR: %s\n' "$1" >&2; exit 1; }

# Extract KEY=value from a manifest file without sourcing it (avoids clobbering
# this script's variables). Prints the value of the first matching line.
read_manifest_value() { sed -n "s/^$1=//p" "$2" | head -1; }

# ── Ensure the dev-shell environment (same bootstrap as profile-brr.sh) ──────
# Re-exec under `nix develop` for a deterministic toolchain, skipping only when
# already inside a dev shell that has the full toolset, or already re-exec'd.
# profile-brr.sh (invoked per ref) inherits BRR_PROFILE_IN_NIX and skips its
# own re-exec.
tools_ready() {
    local t
    for t in cargo perf memtier_benchmark jq curl \
             inferno-collapse-perf inferno-diff-folded inferno-flamegraph; do
        command -v "$t" >/dev/null 2>&1 || return 1
    done
}
if [[ -z "${BRR_PROFILE_IN_NIX:-}" ]]; then
    if [[ -n "${IN_NIX_SHELL:-}" ]] && tools_ready; then
        : # already inside a dev shell with the full toolchain
    elif command -v nix >/dev/null 2>&1 && [[ -f "$REPO_ROOT/flake.nix" ]]; then
        log "Entering 'nix develop' for a deterministic toolchain..."
        exec nix develop "$REPO_ROOT" -c env BRR_PROFILE_IN_NIX=1 bash "$0" "$@"
    fi
fi

tools_ready || die "required tools not found (run inside 'nix develop', with 'inferno' in the dev shell)"

# ── Configuration ─────────────────────────────────────────────────────────────
default_base="main"
git -C "$REPO_ROOT" rev-parse --verify -q origin/main >/dev/null 2>&1 && default_base="origin/main"
BASE_REF="${BRR_PROFILE_BASE:-$default_base}"
HEAD_REF="${BRR_PROFILE_HEAD:-HEAD}"

git -C "$REPO_ROOT" rev-parse --verify -q "$BASE_REF^{commit}" >/dev/null 2>&1 || die "base ref not found: $BASE_REF"
git -C "$REPO_ROOT" rev-parse --verify -q "$HEAD_REF^{commit}" >/dev/null 2>&1 || die "head ref not found: $HEAD_REF"

BASE_SHA="$(git -C "$REPO_ROOT" rev-parse --short "$BASE_REF")"
HEAD_SHA="$(git -C "$REPO_ROOT" rev-parse --short "$HEAD_REF")"

sanitize() { printf '%s' "$1" | tr -c 'A-Za-z0-9._-' '-'; }
BASE_LABEL="base-$(sanitize "$BASE_REF")"
HEAD_LABEL="head-$(sanitize "$HEAD_REF")"

TS="$(date +%Y%m%d-%H%M%S)"
OUTPUT_DIR="${BRR_PROFILE_OUTPUT_DIR:-$HOME/brr-profile/ab-$TS}"
# Absolute, so derived dirs mean the same thing from any working directory.
SCRATCH_DIR="$(realpath -m "${BRR_PROFILE_SCRATCH_DIR:-/scratch}")"
DATA_DIR="${BRR_PROFILE_DATA_DIR:-$SCRATCH_DIR/brr-ab-data}"
WORKTREE_ROOT="${BRR_PROFILE_WORKTREE_DIR:-$SCRATCH_DIR/brr-ab}"
KEYS="${BRR_PROFILE_KEYS:-100000}"

# brr read-path toggle defaults (same as profile-brr.sh). Set and export them
# here so both refs are profiled with identical toggles and the summary below
# reports the values actually used.
export BRR_DIRECT_IO="${BRR_DIRECT_IO:-0}"
export BRR_ENABLE_MMAP="${BRR_ENABLE_MMAP:-1}"
export BRR_SKIP_CHECKSUMS="${BRR_SKIP_CHECKSUMS:-1}"
# Revisions before the moka block cache was removed still honor
# BRR_BLOCK_CACHE; pin it off so an inherited value cannot enable the cache
# on one side of the A/B only.
export BRR_BLOCK_CACHE=0

mkdir -p "$OUTPUT_DIR"

log "A/B profile"
log "  base: $BASE_REF ($BASE_SHA)"
log "  head: $HEAD_REF ($HEAD_SHA)"
log "  output: $OUTPUT_DIR"
log "  shared data: $DATA_DIR ($KEYS keys)"

# ── Shared dataset (generated once so both refs serve identical data) ─────────
# The dataset is built from the CURRENT checkout's brr-testgen, not from either
# ref under test. That is fine for read-path A/Bs (the common case). If BASE and
# HEAD straddle an on-disk SST format change, generate the dataset with a
# format-compatible testgen and pass it in via BRR_PROFILE_DATA_DIR instead.
SHARED_TARGET="$WORKTREE_ROOT/shared-target"
if [[ ! -f "$DATA_DIR/manifests/bench.json" ]]; then
    log "Generating shared dataset..."
    CARGO_TARGET_DIR="$SHARED_TARGET" cargo build --release \
        --manifest-path "$REPO_ROOT/Cargo.toml" -p brr-testgen --bin brr-testgen 2>&1 | tail -1
    mkdir -p "$DATA_DIR"
    "$SHARED_TARGET/release/brr-testgen" -o "$DATA_DIR" -n bench -k "$KEYS" -s 1 \
        --seed 42 --value-format ycsb --table-layout unpartitioned --skip-expected-data 2>&1 | tail -1
    # Write the same key-count sentinel profile-brr.sh checks, so the per-ref
    # runs reuse this dataset instead of wiping and regenerating it.
    echo "$KEYS" >"$DATA_DIR/.brr-profile-keycount"
else
    log "Reusing shared dataset at $DATA_DIR"
fi

# ── Build + profile one ref in an isolated worktree ───────────────────────────
declare -A REF_FOLDED REF_SUMMARY_JSON
WORKTREES=()

run_ref() {
    local ref="$1" label="$2"
    local wt="$WORKTREE_ROOT/wt-$(sanitize "$ref")"
    local target="$WORKTREE_ROOT/target-$(sanitize "$ref")"
    local out="$OUTPUT_DIR/$label"

    log "── [$label] ref=$ref ──"
    rm -rf "$wt"
    git -C "$REPO_ROOT" worktree add --detach --force "$wt" "$ref" >/dev/null 2>&1 \
        || die "git worktree add failed for $ref"
    WORKTREES+=("$wt")

    log "[$label] building brr (release)..."
    CARGO_TARGET_DIR="$target" cargo build --release \
        --manifest-path "$wt/Cargo.toml" -p brr-server --bin brr 2>&1 | tail -1
    local brr_bin="$target/release/brr"
    [[ -x "$brr_bin" ]] || die "[$label] build produced no brr binary"

    # Run the single-point hunt against the shared dataset with folded output.
    # Load params + brr toggles are inherited from the environment.
    BRR_PROFILE_BRR_BIN="$brr_bin" \
    BRR_PROFILE_DATA_DIR="$DATA_DIR" \
    BRR_PROFILE_OUTPUT_DIR="$out" \
    BRR_PROFILE_SCENARIO="$label" \
    BRR_PROFILE_FOLD=1 \
    BRR_PROFILE_KEYS="$KEYS" \
        "$SCRIPT_DIR/profile-brr.sh"

    # Read pointers WITHOUT sourcing — the manifest defines OUTPUT_DIR etc.,
    # which would clobber this script's own variables and misplace outputs.
    local manifest="$out/profile-manifest.env"
    local folded summary_json
    folded="$(read_manifest_value FOLDED "$manifest")"
    summary_json="$(read_manifest_value SUMMARY_JSON "$manifest")"
    [[ -f "$folded" ]] || die "[$label] folded stacks missing: $folded"
    REF_FOLDED[$label]="$folded"
    REF_SUMMARY_JSON[$label]="$summary_json"
}

cleanup() {
    if [[ "${BRR_PROFILE_KEEP_WORKTREES:-0}" != "1" ]]; then
        for wt in "${WORKTREES[@]:-}"; do
            [[ -n "$wt" ]] || continue
            git -C "$REPO_ROOT" worktree remove --force "$wt" 2>/dev/null || rm -rf "$wt"
        done
        git -C "$REPO_ROOT" worktree prune 2>/dev/null || true
    fi
}
trap cleanup EXIT

# Sequential, same cores → fair comparison.
run_ref "$BASE_REF" "$BASE_LABEL"
run_ref "$HEAD_REF" "$HEAD_LABEL"

BASE_FOLDED="${REF_FOLDED[$BASE_LABEL]}"
HEAD_FOLDED="${REF_FOLDED[$HEAD_LABEL]}"

# ── Flamegraphs + differential flamegraph ─────────────────────────────────────
log "Rendering flamegraphs..."
inferno-flamegraph --title "$BASE_REF ($BASE_SHA)" "$BASE_FOLDED" >"$OUTPUT_DIR/$BASE_LABEL.svg"
inferno-flamegraph --title "$HEAD_REF ($HEAD_SHA)" "$HEAD_FOLDED" >"$OUTPUT_DIR/$HEAD_LABEL.svg"

# Differential: base = "before", head = "after". Red frames grew in HEAD.
DIFF_SVG="$OUTPUT_DIR/diff.svg"
inferno-diff-folded "$BASE_FOLDED" "$HEAD_FOLDED" \
    | inferno-flamegraph --title "diff: $BASE_REF -> $HEAD_REF (red = hotter in head)" \
    >"$DIFF_SVG"

# ── Text summary ──────────────────────────────────────────────────────────────
metric() { jq -r "$2 // 0" "${REF_SUMMARY_JSON[$1]}"; }
delta_pct() { awk -v a="$1" -v b="$2" 'BEGIN{ if(a==0){print "n/a"}else{printf "%+.1f%%", (b-a)*100/a} }'; }

base_ops="$(metric "$BASE_LABEL" '.brr.ops_per_sec')"
head_ops="$(metric "$HEAD_LABEL" '.brr.ops_per_sec')"
base_p99="$(metric "$BASE_LABEL" '.brr.p99_latency_ms')"
head_p99="$(metric "$HEAD_LABEL" '.brr.p99_latency_ms')"
base_p999="$(metric "$BASE_LABEL" '.brr.p999_latency_ms')"
head_p999="$(metric "$HEAD_LABEL" '.brr.p999_latency_ms')"
base_avg="$(metric "$BASE_LABEL" '.brr.avg_latency_ms')"
head_avg="$(metric "$HEAD_LABEL" '.brr.avg_latency_ms')"

# Self (exclusive) per-function sample share from folded stacks: the count of
# each collapsed stack is attributed to its leaf frame. Self time localizes a
# regression to the function actually running, unlike inclusive time where
# broad parent frames (and the per-thread comm root that leads every stack)
# dominate the ranking with scheduling noise.
fn_totals() {
    awk '
    {
        count = $NF + 0
        line = $0
        sub(/ [0-9]+$/, "", line)
        n = split(line, frames, ";")
        leaf = frames[n]
        tot[leaf] += count
        total += count
    }
    END {
        for (f in tot) printf "%d\t%s\n", tot[f], f
        printf "%d\t__TOTAL__\n", total
    }' "$1"
}
fn_totals "$BASE_FOLDED" >"$OUTPUT_DIR/.base.tot"
fn_totals "$HEAD_FOLDED" >"$OUTPUT_DIR/.head.tot"

# Merge into a delta table (percentage-points of self CPU samples).
awk -F'\t' '
    FNR==NR { b[$2]=$1; if($2=="__TOTAL__") bt=$1; next }
    { h[$2]=$1; if($2=="__TOTAL__") ht=$1 }
    END {
        for (f in b) all[f]=1
        for (f in h) all[f]=1
        for (f in all) {
            if (f == "__TOTAL__") continue
            bp = (bt > 0) ? b[f]/bt*100 : 0
            hp = (ht > 0) ? h[f]/ht*100 : 0
            printf "%.4f\t%.2f\t%.2f\t%s\n", hp-bp, bp, hp, f
        }
    }' "$OUTPUT_DIR/.base.tot" "$OUTPUT_DIR/.head.tot" \
    | sort -t$'\t' -k1,1 -rn >"$OUTPUT_DIR/.fn-delta.tsv"

SUMMARY="$OUTPUT_DIR/summary.txt"
{
    echo "════════════════════════════════════════════════════════════════════"
    echo " A/B profile: $BASE_REF ($BASE_SHA)  vs  $HEAD_REF ($HEAD_SHA)"
    echo "════════════════════════════════════════════════════════════════════"
    echo
    echo "Load: keys=$KEYS connections=${BRR_PROFILE_CONNECTIONS:-128} pipeline=${BRR_PROFILE_PIPELINE:-10} test-time=${BRR_PROFILE_TEST_TIME:-20}s"
    echo "Toggles: DIRECT_IO=$BRR_DIRECT_IO MMAP=$BRR_ENABLE_MMAP SKIP_CHECKSUMS=$BRR_SKIP_CHECKSUMS"
    echo
    printf '%-16s %16s %16s %12s\n' "Metric" "base" "head" "delta"
    printf '%-16s %16s %16s %12s\n' "----------------" "----------------" "----------------" "------------"
    printf '%-16s %16.0f %16.0f %12s\n' "ops/sec" "$base_ops" "$head_ops" "$(delta_pct "$base_ops" "$head_ops")"
    printf '%-16s %16.3f %16.3f %12s\n' "avg latency ms" "$base_avg" "$head_avg" "$(delta_pct "$base_avg" "$head_avg")"
    printf '%-16s %16.3f %16.3f %12s\n' "p99 latency ms" "$base_p99" "$head_p99" "$(delta_pct "$base_p99" "$head_p99")"
    printf '%-16s %16.3f %16.3f %12s\n' "p99.9 latency ms" "$base_p999" "$head_p999" "$(delta_pct "$base_p999" "$head_p999")"
    echo
    echo "Hotspot shift (self CPU sample share, percentage points):"
    echo
    echo "  Hotter in HEAD (potential regressions):"
    printf '    %+7s  %7s  %7s  %s\n' "Δpp" "base%" "head%" "function"
    head -n 10 "$OUTPUT_DIR/.fn-delta.tsv" \
        | awk -F'\t' '$1+0 > 0.05 { printf "    %+7.2f  %7.2f  %7.2f  %s\n", $1, $2, $3, $4 }'
    echo
    echo "  Hotter in BASE (improvements in head):"
    printf '    %+7s  %7s  %7s  %s\n' "Δpp" "base%" "head%" "function"
    tac "$OUTPUT_DIR/.fn-delta.tsv" | head -n 10 \
        | awk -F'\t' '$1+0 < -0.05 { printf "    %+7.2f  %7.2f  %7.2f  %s\n", $1, $2, $3, $4 }'
    echo
    echo "Artifacts:"
    echo "  diff flamegraph:  $DIFF_SVG"
    echo "  base flamegraph:  $OUTPUT_DIR/$BASE_LABEL.svg"
    echo "  head flamegraph:  $OUTPUT_DIR/$HEAD_LABEL.svg"
    echo "  per-ref results:  $OUTPUT_DIR/{$BASE_LABEL,$HEAD_LABEL}/"
} >"$SUMMARY"

rm -f "$OUTPUT_DIR/.base.tot" "$OUTPUT_DIR/.head.tot" "$OUTPUT_DIR/.fn-delta.tsv"

echo
cat "$SUMMARY"
echo
log "Diff flamegraph: $DIFF_SVG"
log "Summary: $SUMMARY"
