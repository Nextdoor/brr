#!/usr/bin/env bash
#
# Compare compression codecs end-to-end using memtier_benchmark.
#
# Generates identical datasets with different compression settings, then runs
# the same memtier connection sweep against each one. All processes are pinned
# to specific cores to eliminate cross-talk noise.
#
# Prerequisites:
#   - memtier_benchmark, jq, taskset
#   - Optional: perf (for flamegraph capture at the profiling point)
#
# Usage:
#   scripts/compression-comparison.sh [OPTIONS]
#
# Example:
#   scripts/compression-comparison.sh --data-dir /tmp/brr-compression-bench

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# ─── Defaults ──────────────────────────────────────────────────────────────

DATA_DIR=""
RESULTS_DIR=""
NUM_KEYS=500000
VALUE_SIZE=1024
SEED=42
BRR_BINARY=""
PORT=6389
STARTUP_URL="http://127.0.0.1:8080/startup"

# Core pinning: brr gets cores 2-5, memtier gets cores 0-1.
BRR_CORES="2-5"
MEMTIER_CORES="0-1"

# Sweep parameters
CONNECTIONS="1,4,16,64,128,256"
PIPELINE=10
TEST_TIME=30
WARMUP_TIME=10

# Perf capture at a specific connection count (0 = disabled)
PERF_CONNECTIONS=128

# Codecs to test (space-separated)
CODECS="none lz4 lz4+dict zstd zstd+dict"

# ─── Parse args ────────────────────────────────────────────────────────────

usage() {
    cat <<'EOF'
Usage: compression-comparison.sh [OPTIONS]

Required:
  --data-dir DIR          Directory for generated SST data and results

Optional:
  --results-dir DIR       Directory for benchmark results (default: <data-dir>/results)
  --brr-binary PATH       Path to brr binary (default: auto-build release)
  --num-keys NUM          Number of keys per dataset (default: 500000)
  --value-size NUM        Value size in bytes (default: 1024)
  --seed NUM              Random seed for reproducibility (default: 42)
  --port NUM              server port for brr (default: 6389)
  --brr-cores CPUSET      Cores for brr (default: 2-5)
  --memtier-cores CPUSET  Cores for memtier (default: 0-1)
  --connections LIST      Connection counts CSV (default: 1,4,16,64,128,256)
  --pipeline NUM          Pipeline depth (default: 10)
  --test-time SECS        Measurement duration per point (default: 30)
  --warmup-time SECS      Warmup duration per point (default: 10)
  --perf-connections NUM  Capture perf at this connection count (default: 128, 0=disabled)
  --codecs LIST           Space-separated codec list (default: "none lz4 lz4+dict zstd zstd+dict")
  --help                  Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --data-dir)         DATA_DIR="$2"; shift 2 ;;
        --results-dir)      RESULTS_DIR="$2"; shift 2 ;;
        --brr-binary)       BRR_BINARY="$2"; shift 2 ;;
        --num-keys)         NUM_KEYS="$2"; shift 2 ;;
        --value-size)       VALUE_SIZE="$2"; shift 2 ;;
        --seed)             SEED="$2"; shift 2 ;;
        --port)             PORT="$2"; shift 2 ;;
        --brr-cores)        BRR_CORES="$2"; shift 2 ;;
        --memtier-cores)    MEMTIER_CORES="$2"; shift 2 ;;
        --connections)      CONNECTIONS="$2"; shift 2 ;;
        --pipeline)         PIPELINE="$2"; shift 2 ;;
        --test-time)        TEST_TIME="$2"; shift 2 ;;
        --warmup-time)      WARMUP_TIME="$2"; shift 2 ;;
        --perf-connections) PERF_CONNECTIONS="$2"; shift 2 ;;
        --codecs)           CODECS="$2"; shift 2 ;;
        --help)             usage; exit 0 ;;
        *)                  echo "Unknown option: $1" >&2; usage >&2; exit 1 ;;
    esac
done

if [[ -z "$DATA_DIR" ]]; then
    echo "ERROR: --data-dir is required" >&2
    usage >&2
    exit 1
fi

[[ -z "$RESULTS_DIR" ]] && RESULTS_DIR="$DATA_DIR/results"

# ─── Helpers ───────────────────────────────────────────────────────────────

log() { printf '[compression-cmp] %s\n' "$1"; }

require_tool() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "Required tool not found: $1" >&2
        exit 1
    fi
}

require_tool memtier_benchmark
require_tool jq
require_tool taskset

# ─── Build brr ─────────────────────────────────────────────────────────────

if [[ -z "$BRR_BINARY" ]]; then
    log "Building brr in release mode..."
    cargo build --release --manifest-path "$REPO_ROOT/Cargo.toml" -p brr-server 2>&1 | tail -1
    BRR_BINARY="$REPO_ROOT/target/release/brr"
fi

TESTGEN_BINARY="$REPO_ROOT/target/release/brr-testgen"
if [[ ! -x "$TESTGEN_BINARY" ]]; then
    log "Building brr-testgen in release mode..."
    cargo build --release --manifest-path "$REPO_ROOT/Cargo.toml" -p brr-testgen 2>&1 | tail -1
fi

# ─── Codec definitions ────────────────────────────────────────────────────

# Returns testgen args for a given codec name.
codec_testgen_args() {
    local codec="$1"
    case "$codec" in
        none)       echo "--compression none" ;;
        lz4)        echo "--compression lz4" ;;
        lz4+dict)   echo "--compression lz4 --dict-bytes 16384" ;;
        zstd)       echo "--compression zstd" ;;
        zstd+dict)  echo "--compression zstd --dict-bytes 16384" ;;
        *) echo "Unknown codec: $codec" >&2; exit 1 ;;
    esac
}

# ─── Generate datasets ────────────────────────────────────────────────────

generate_dataset() {
    local codec="$1"
    local codec_dir="$DATA_DIR/$codec"

    if [[ -d "$codec_dir/manifests" ]]; then
        log "Dataset for $codec already exists, skipping generation"
        return
    fi

    log "Generating dataset: $codec ($NUM_KEYS keys, ${VALUE_SIZE}B values, seed=$SEED)"
    mkdir -p "$codec_dir"

    local extra_args
    extra_args=$(codec_testgen_args "$codec")

    # shellcheck disable=SC2086
    "$TESTGEN_BINARY" \
        -o "$codec_dir" \
        -n bench \
        -k "$NUM_KEYS" \
        -s 1 \
        --seed "$SEED" \
        --value-format ycsb-compressible \
        --value-size "$VALUE_SIZE" \
        --table-layout unpartitioned \
        --skip-expected-data \
        $extra_args \
        2>&1 | sed "s/^/  [$codec] /"
}

# ─── Run benchmark for one codec ──────────────────────────────────────────

run_codec_benchmark() {
    local codec="$1"
    local codec_dir="$DATA_DIR/$codec"
    local codec_results="$RESULTS_DIR/$codec"
    local manifest="$codec_dir/manifests/bench.json"

    mkdir -p "$codec_results"

    log "Starting brr for $codec (pinned to cores $BRR_CORES)..."
    taskset -c "$BRR_CORES" "$BRR_BINARY" serve-in-place "$manifest" \
        --bind "127.0.0.1:$PORT" 2>"$codec_results/brr-stderr.log" &
    local brr_pid=$!

    # Wait for startup
    "$SCRIPT_DIR/wait-for-brr.sh" \
        --url "$STARTUP_URL" \
        --pid "$brr_pid" \
        --timeout 120

    log "brr started (PID=$brr_pid), running memtier sweep for $codec..."

    # Determine perf mode
    local perf_mode="none"
    local perf_args=()
    if (( PERF_CONNECTIONS > 0 )) && command -v perf >/dev/null 2>&1; then
        perf_mode="both"
        perf_args=(
            --brr-pid "$brr_pid"
            --perf "$perf_mode"
            --profile-connections "$PERF_CONNECTIONS"
            --profile-pipeline "$PIPELINE"
        )
    fi

    # Run the sweep pinned to memtier cores
    taskset -c "$MEMTIER_CORES" "$SCRIPT_DIR/memtier-sweep.sh" \
        --mode connection \
        --scenario "$codec" \
        --host 127.0.0.1 \
        --port "$PORT" \
        --key-maximum "$NUM_KEYS" \
        --connections "$CONNECTIONS" \
        --pipeline "$PIPELINE" \
        --test-time "$TEST_TIME" \
        --warmup-time "$WARMUP_TIME" \
        --output-dir "$codec_results" \
        "${perf_args[@]}"

    # Stop brr
    log "Stopping brr for $codec..."
    kill "$brr_pid" 2>/dev/null || true
    wait "$brr_pid" 2>/dev/null || true
    sleep 2
}

# ─── Comparison table ─────────────────────────────────────────────────────

print_comparison_table() {
    log "Building comparison table..."

    local sep
    sep=$(printf '=%.0s' {1..100})
    echo ""
    echo "$sep"
    echo "  COMPRESSION COMPARISON RESULTS"
    echo "$sep"
    echo ""

    # Header
    printf "%-12s %8s %12s %10s %10s %10s\n" \
        "Codec" "Conns" "Ops/sec" "Avg(ms)" "P99(ms)" "P99.9(ms)"
    printf '%.0s─' {1..70}
    echo ""

    # Data rows
    for codec in $CODECS; do
        local codec_results="$RESULTS_DIR/$codec"
        for summary in "$codec_results"/benchmark-*.json; do
            [[ -f "$summary" ]] || continue
            # Skip warmup files
            [[ "$summary" == *-warmup-* ]] && continue
            # Skip raw memtier files
            [[ "$summary" == *-raw.json ]] && continue

            local conns ops avg p99 p999
            conns=$(jq -r '.metadata.connections' "$summary")
            ops=$(jq -r '.brr.ops_per_sec | floor' "$summary")
            avg=$(jq -r '.brr.avg_latency_ms' "$summary")
            p99=$(jq -r '.brr.p99_latency_ms' "$summary")
            p999=$(jq -r '.brr.p999_latency_ms' "$summary")

            printf "%-12s %8s %12s %10s %10s %10s\n" \
                "$codec" "$conns" "$ops" "$avg" "$p99" "$p999"
        done
    done

    echo ""

    # Relative comparison (ops/sec vs 'none' baseline)
    echo "Relative throughput (vs none baseline):"
    printf '%.0s─' {1..70}
    echo ""

    # Parse connection counts
    IFS=',' read -r -a conn_array <<< "$CONNECTIONS"

    for conns in "${conn_array[@]}"; do
        local baseline_file="$RESULTS_DIR/none/benchmark-none-c${conns}-p${PIPELINE}.json"
        if [[ ! -f "$baseline_file" ]]; then
            continue
        fi
        local baseline_ops
        baseline_ops=$(jq -r '.brr.ops_per_sec' "$baseline_file")

        printf "\n  c=%s (baseline: %.0f ops/sec):\n" "$conns" "$baseline_ops"
        for codec in $CODECS; do
            [[ "$codec" == "none" ]] && continue
            local f="$RESULTS_DIR/$codec/benchmark-${codec}-c${conns}-p${PIPELINE}.json"
            if [[ ! -f "$f" ]]; then
                continue
            fi
            local ops pct
            ops=$(jq -r '.brr.ops_per_sec' "$f")
            pct=$(awk -v o="$ops" -v b="$baseline_ops" 'BEGIN { printf "%.1f", (o - b) * 100 / b }')
            printf "    %-12s %+.1f%%  (%0.f ops/sec)\n" "$codec" "$pct" "$ops"
        done
    done

    echo ""
    echo "$sep"
    echo "  Results saved to: $RESULTS_DIR"
    echo "$sep"
}

# ─── Main ──────────────────────────────────────────────────────────────────

mkdir -p "$DATA_DIR" "$RESULTS_DIR"

log "Configuration:"
log "  Data dir:     $DATA_DIR"
log "  Results dir:  $RESULTS_DIR"
log "  Keys:         $NUM_KEYS"
log "  Value size:   ${VALUE_SIZE}B"
log "  Codecs:       $CODECS"
log "  BRR cores:    $BRR_CORES"
log "  Memtier cores: $MEMTIER_CORES"
log "  Connections:  $CONNECTIONS"
log "  Pipeline:     $PIPELINE"
log "  Test time:    ${TEST_TIME}s + ${WARMUP_TIME}s warmup"

# Phase 1: Generate all datasets
log ""
log "=== Phase 1: Generating datasets ==="
for codec in $CODECS; do
    generate_dataset "$codec"
done

# Phase 2: Run benchmarks sequentially
log ""
log "=== Phase 2: Running benchmarks ==="
for codec in $CODECS; do
    run_codec_benchmark "$codec"
done

# Phase 3: Print results
print_comparison_table
