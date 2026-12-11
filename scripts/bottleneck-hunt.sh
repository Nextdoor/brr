#!/usr/bin/env bash
#
# Run one benchmark point against a running BRR and capture enough profiling
# data to explain the result.
#
# This is the fast local loop:
# - optional warmup
# - one measured memtier point
# - optional perf capture
# - optional pprof CPU / heap capture
# - a compact text summary with the hottest frames
#

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

HOST="127.0.0.1"
PORT=6379
STATUS_BASE_URL="http://127.0.0.1:8080"
SCENARIO="disk-bottleneck-hunt"
OUTPUT_DIR="."
KEY_PREFIX="bench:"
KEY_MINIMUM=1
KEY_MAXIMUM=""
CONNECTIONS=128
PIPELINE=10
TEST_TIME=20
WARMUP_TIME=0
MAX_THREADS=8
PROFILE_MODE="auto"
CAPTURE_HEAP=false
BRR_PID=""
TOP_N=20
WAIT_TIMEOUT_SECS=600
PPROF_TOP_BIN=""
EXPECTED_DISK_READ_BYTES_PER_OP=""
ASSERT_DISK_OP_RATIO_MIN=""
ASSERT_DISK_OP_RATIO_MAX=""

CPU_PROFILE_PID=""
CPU_PROFILE_FILE=""
CPU_PROFILE_LOG=""
CPU_PROFILE_TOP=""
HEAP_PROFILE_FILE=""
HEAP_PROFILE_LOG=""
HUNT_SUMMARY_FILE=""

usage() {
    cat <<'EOF'
Usage: bottleneck-hunt.sh [OPTIONS]

Required:
  --key-maximum NUM       Highest benchmark key id

Benchmark point:
  --connections NUM       Total client connections (default: 128)
  --pipeline NUM          Pipeline depth (default: 10)
  --test-time SECONDS     Measured run time (default: 20)
  --warmup-time SECONDS   Warmup time before profiling (default: 0)
  --max-threads NUM       Max memtier worker threads (default: 8)

Target:
  --host HOST             Server host (default: 127.0.0.1)
  --port PORT             Server port (default: 6379)
  --status-base-url URL   HTTP status base URL (default: http://127.0.0.1:8080)
  --wait-timeout SECONDS  Startup wait timeout (default: 600)
  --brr-pid PID           BRR pid for perf capture and /proc/PID/io accounting

Output:
  --scenario NAME         Result prefix label (default: disk-bottleneck-hunt)
  --output-dir DIR        Output directory (default: .)
  --key-prefix PREFIX     Key prefix (default: bench:)
  --key-minimum NUM       Lowest benchmark key id (default: 1)

Profiling:
  --profile MODE          one of: auto, none, perf, pprof, both (default: auto)
  --heap-profile          Also capture a post-run heap profile
  --top N                 Top frames to include in the hotspot summary (default: 20)
  --pprof-top-bin PATH    Path to brr-pprof-top (default: target/release/brr-pprof-top if present)

Disk-read assertion:
  --expected-disk-read-bytes-per-op N
                          Expected storage bytes read per operation
  --assert-disk-op-ratio-min F
                          Fail if (read_bytes / expected_bytes_per_op) / ops < F
  --assert-disk-op-ratio-max F
                          Fail if (read_bytes / expected_bytes_per_op) / ops > F

  --help                  Show this help
EOF
}

log() {
    printf '[bottleneck-hunt] %s\n' "$1"
}

require_tool() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "Required tool not found: $1" >&2
        exit 1
    fi
}

pick_thread_count() {
    local connections="$1"
    local max_threads="$2"
    local threads="$connections"

    if (( threads > max_threads )); then
        threads="$max_threads"
    fi

    while (( threads > 1 )); do
        if (( connections % threads == 0 )); then
            echo "$threads"
            return
        fi
        threads=$((threads - 1))
    done

    echo 1
}

run_memtier_raw() {
    local duration="$1"
    local json_out="$2"
    local log_out="$3"
    local threads="$4"
    local clients="$5"
    local timeout_secs=$((duration + 30))

    local cmd=(
        memtier_benchmark
        -s "$HOST"
        -p "$PORT"
        --key-pattern=R:R
        --key-prefix="$KEY_PREFIX"
        --key-minimum="$KEY_MINIMUM"
        --key-maximum="$KEY_MAXIMUM"
        --ratio=0:1
        --pipeline="$PIPELINE"
        -t "$threads"
        -c "$clients"
        --test-time="$duration"
        --hide-histogram
        --json-out-file="$json_out"
    )

    {
        printf 'command:'
        printf ' %q' "${cmd[@]}"
        printf '\n'
    } >"$log_out"

    timeout "$timeout_secs" "${cmd[@]}" >>"$log_out" 2>&1
}

wait_for_startup() {
    if [[ -z "$STATUS_BASE_URL" ]]; then
        return
    fi

    require_tool curl
    "$SCRIPT_DIR/wait-for-brr.sh" \
        --url "${STATUS_BASE_URL%/}/startup" \
        --timeout "$WAIT_TIMEOUT_SECS"
}

resolve_pprof_top_bin() {
    if [[ -n "$PPROF_TOP_BIN" ]]; then
        return
    fi

    if [[ -x "$REPO_ROOT/target/release/brr-pprof-top" ]]; then
        PPROF_TOP_BIN="$REPO_ROOT/target/release/brr-pprof-top"
    fi
}

cleanup() {
    if [[ -n "$CPU_PROFILE_PID" ]]; then
        kill "$CPU_PROFILE_PID" 2>/dev/null || true
        wait "$CPU_PROFILE_PID" 2>/dev/null || true
        CPU_PROFILE_PID=""
    fi
}

trap cleanup EXIT

capture_cpu_profile() {
    local seconds="$1"
    local output="$2"
    local log_file="$3"
    local url="${STATUS_BASE_URL%/}/debug/pprof/profile?seconds=$seconds"
    local http_code

    http_code=$(curl -sS -o "$output" -w '%{http_code}' --max-time "$((seconds + 15))" "$url" 2>"$log_file" || true)
    if [[ "$http_code" != "200" ]]; then
        {
            echo "CPU profile request failed"
            echo "url: $url"
            echo "http_code: ${http_code:-curl_failed}"
        } >>"$log_file"
        rm -f "$output"
        return 1
    fi
}

capture_heap_profile() {
    local output="$1"
    local log_file="$2"
    local url="${STATUS_BASE_URL%/}/debug/pprof/heap"
    local http_code

    http_code=$(curl -sS -o "$output" -w '%{http_code}' --max-time 30 "$url" 2>"$log_file" || true)
    if [[ "$http_code" != "200" ]]; then
        {
            echo "Heap profile request failed"
            echo "url: $url"
            echo "http_code: ${http_code:-curl_failed}"
        } >>"$log_file"
        rm -f "$output"
        return 1
    fi
}

write_hunt_summary() {
    local summary_json="$1"
    local threads="$2"
    local clients="$3"
    local perf_requested="$4"
    local pprof_requested="$5"
    local perf_enabled="$6"
    local pprof_enabled="$7"
    local prefix="$8"

    local ops p99 p999 avg read_mb perf_stat_file perf_data_file perf_script_file disk_ratio
    ops=$(jq -r '.brr.ops_per_sec' "$summary_json")
    avg=$(jq -r '.brr.avg_latency_ms' "$summary_json")
    p99=$(jq -r '.brr.p99_latency_ms' "$summary_json")
    p999=$(jq -r '.brr.p999_latency_ms' "$summary_json")
    read_mb=$(jq -r '.process_io.read_bytes / 1024 / 1024' "$summary_json")
    perf_stat_file=$(jq -r '.profile.perf_stat_file // empty' "$summary_json")
    perf_data_file=$(jq -r '.profile.perf_data_file // empty' "$summary_json")
    perf_script_file=$(jq -r '.profile.perf_script_file // empty' "$summary_json")
    disk_ratio=$(jq -r '.disk_read_assertion.op_ratio // empty' "$summary_json")

    {
        echo "Scenario: $SCENARIO"
        echo "Target: ${HOST}:${PORT}"
        echo "Point: c=${CONNECTIONS} p=${PIPELINE} t=${threads} cpt=${clients}"
        echo "Measurement: test=${TEST_TIME}s warmup=${WARMUP_TIME}s"
        echo
        echo "Result:"
        echo "  ops/sec: ${ops}"
        echo "  avg latency ms: ${avg}"
        echo "  p99 latency ms: ${p99}"
        echo "  p99.9 latency ms: ${p999}"
        echo "  process read MB: ${read_mb}"
        if [[ -n "$disk_ratio" ]]; then
            echo "  disk read op ratio: ${disk_ratio}"
        fi
        echo
        echo "Profiling:"
        echo "  requested:"
        echo "    perf: ${perf_requested}"
        echo "    pprof: ${pprof_requested}"
        echo "  captured:"
        echo "    perf: ${perf_enabled}"
        echo "    pprof cpu: ${pprof_enabled}"
        if [[ -n "$perf_stat_file" ]]; then
            echo "  perf stat: ${perf_stat_file}"
        fi
        if [[ -n "$perf_data_file" ]]; then
            echo "  perf data: ${perf_data_file}"
        fi
        if [[ -n "$perf_script_file" ]]; then
            echo "  perf script: ${perf_script_file}"
        fi
        if [[ -n "$CPU_PROFILE_FILE" && -f "$CPU_PROFILE_FILE" ]]; then
            echo "  cpu profile: $(basename "$CPU_PROFILE_FILE")"
        fi
        if [[ -n "$CPU_PROFILE_TOP" && -f "$CPU_PROFILE_TOP" ]]; then
            echo "  cpu hotspot summary: $(basename "$CPU_PROFILE_TOP")"
        fi
        if [[ -n "$HEAP_PROFILE_FILE" && -f "$HEAP_PROFILE_FILE" ]]; then
            echo "  heap profile: $(basename "$HEAP_PROFILE_FILE")"
        fi
        echo

        if [[ -n "$CPU_PROFILE_TOP" && -f "$CPU_PROFILE_TOP" ]]; then
            echo "CPU Hotspots"
            echo "============"
            cat "$CPU_PROFILE_TOP"
            echo
        elif [[ -n "$CPU_PROFILE_LOG" && -s "$CPU_PROFILE_LOG" ]]; then
            echo "CPU Profile Log"
            echo "==============="
            cat "$CPU_PROFILE_LOG"
            echo
        fi

        if [[ -n "$perf_stat_file" && -f "$OUTPUT_DIR/$perf_stat_file" ]]; then
            echo "perf stat"
            echo "========="
            cat "$OUTPUT_DIR/$perf_stat_file"
            echo
        fi

        local perf_report="${prefix}-perf-report.txt"
        if [[ -f "$perf_report" ]]; then
            echo "perf report --stdio"
            echo "==================="
            sed -n '1,80p' "$perf_report"
            echo
        fi
    } >"$HUNT_SUMMARY_FILE"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --host)
            HOST="$2"
            shift 2
            ;;
        --port)
            PORT="$2"
            shift 2
            ;;
        --status-base-url)
            STATUS_BASE_URL="$2"
            shift 2
            ;;
        --scenario)
            SCENARIO="$2"
            shift 2
            ;;
        --output-dir)
            OUTPUT_DIR="$2"
            shift 2
            ;;
        --key-prefix)
            KEY_PREFIX="$2"
            shift 2
            ;;
        --key-minimum)
            KEY_MINIMUM="$2"
            shift 2
            ;;
        --key-maximum)
            KEY_MAXIMUM="$2"
            shift 2
            ;;
        --connections)
            CONNECTIONS="$2"
            shift 2
            ;;
        --pipeline)
            PIPELINE="$2"
            shift 2
            ;;
        --test-time)
            TEST_TIME="$2"
            shift 2
            ;;
        --warmup-time)
            WARMUP_TIME="$2"
            shift 2
            ;;
        --max-threads)
            MAX_THREADS="$2"
            shift 2
            ;;
        --profile)
            PROFILE_MODE="$2"
            shift 2
            ;;
        --heap-profile)
            CAPTURE_HEAP=true
            shift
            ;;
        --brr-pid)
            BRR_PID="$2"
            shift 2
            ;;
        --top)
            TOP_N="$2"
            shift 2
            ;;
        --wait-timeout)
            WAIT_TIMEOUT_SECS="$2"
            shift 2
            ;;
        --pprof-top-bin)
            PPROF_TOP_BIN="$2"
            shift 2
            ;;
        --expected-disk-read-bytes-per-op)
            EXPECTED_DISK_READ_BYTES_PER_OP="$2"
            shift 2
            ;;
        --assert-disk-op-ratio-min)
            ASSERT_DISK_OP_RATIO_MIN="$2"
            shift 2
            ;;
        --assert-disk-op-ratio-max)
            ASSERT_DISK_OP_RATIO_MAX="$2"
            shift 2
            ;;
        --help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            usage >&2
            exit 1
            ;;
    esac
done

if [[ -z "$KEY_MAXIMUM" ]]; then
    echo "--key-maximum is required" >&2
    usage >&2
    exit 1
fi

case "$PROFILE_MODE" in
    auto|none|perf|pprof|both)
        ;;
    *)
        echo "Unknown --profile mode: $PROFILE_MODE" >&2
        exit 1
        ;;
esac

require_tool memtier_benchmark
require_tool jq
require_tool curl

mkdir -p "$OUTPUT_DIR"
resolve_pprof_top_bin
wait_for_startup

threads=$(pick_thread_count "$CONNECTIONS" "$MAX_THREADS")
clients=$((CONNECTIONS / threads))
prefix="$OUTPUT_DIR/benchmark-${SCENARIO}-c${CONNECTIONS}-p${PIPELINE}"
warmup_json="${prefix}-warmup-raw.json"
warmup_log="${prefix}-warmup.log"
summary_json="${prefix}.json"
HUNT_SUMMARY_FILE="${prefix}-hunt-summary.txt"

want_perf=false
want_pprof=false

case "$PROFILE_MODE" in
    none)
        ;;
    perf)
        want_perf=true
        ;;
    pprof)
        want_pprof=true
        ;;
    both)
        want_perf=true
        want_pprof=true
        ;;
    auto)
        if [[ -n "$BRR_PID" ]] && command -v perf >/dev/null 2>&1; then
            want_perf=true
        fi
        if [[ -n "$STATUS_BASE_URL" ]]; then
            want_pprof=true
        fi
        ;;
esac

if [[ "$want_perf" == true && -z "$BRR_PID" ]]; then
    echo "--brr-pid is required for perf capture" >&2
    exit 1
fi

if [[ "$want_perf" == true ]]; then
    require_tool perf
fi

log "Scenario: $SCENARIO"
log "Target: ${HOST}:${PORT}"
log "Point: c=${CONNECTIONS} p=${PIPELINE} t=${threads} cpt=${clients}"

if (( WARMUP_TIME > 0 )); then
    log "Warmup: ${WARMUP_TIME}s"
    run_memtier_raw "$WARMUP_TIME" "$warmup_json" "$warmup_log" "$threads" "$clients"
fi

if [[ "$want_pprof" == true ]]; then
    CPU_PROFILE_FILE="${prefix}-cpu-profile.pb"
    CPU_PROFILE_LOG="${prefix}-cpu-profile.log"
    rm -f "$CPU_PROFILE_FILE" "$CPU_PROFILE_LOG"
    capture_cpu_profile "$TEST_TIME" "$CPU_PROFILE_FILE" "$CPU_PROFILE_LOG" &
    CPU_PROFILE_PID=$!
    sleep 1
fi

memtier_cmd=(
    "$SCRIPT_DIR/memtier-sweep.sh"
    --mode matrix
    --scenario "$SCENARIO"
    --host "$HOST"
    --port "$PORT"
    --key-prefix "$KEY_PREFIX"
    --key-minimum "$KEY_MINIMUM"
    --key-maximum "$KEY_MAXIMUM"
    --connections "$CONNECTIONS"
    --pipelines "$PIPELINE"
    --test-time "$TEST_TIME"
    --warmup-time 0
    --max-threads "$MAX_THREADS"
    --output-dir "$OUTPUT_DIR"
)

if [[ "$want_perf" == true ]]; then
    memtier_cmd+=(
        --brr-pid "$BRR_PID"
        --perf both
    )
elif [[ -n "$BRR_PID" ]]; then
    memtier_cmd+=(
        --brr-pid "$BRR_PID"
    )
fi

if [[ -n "$EXPECTED_DISK_READ_BYTES_PER_OP" ]]; then
    memtier_cmd+=(
        --expected-disk-read-bytes-per-op "$EXPECTED_DISK_READ_BYTES_PER_OP"
    )
fi

if [[ -n "$ASSERT_DISK_OP_RATIO_MIN" ]]; then
    memtier_cmd+=(
        --assert-disk-op-ratio-min "$ASSERT_DISK_OP_RATIO_MIN"
    )
fi

if [[ -n "$ASSERT_DISK_OP_RATIO_MAX" ]]; then
    memtier_cmd+=(
        --assert-disk-op-ratio-max "$ASSERT_DISK_OP_RATIO_MAX"
    )
fi

"${memtier_cmd[@]}"

pprof_captured=false
if [[ -n "$CPU_PROFILE_PID" ]]; then
    if wait "$CPU_PROFILE_PID"; then
        pprof_captured=true
    fi
    CPU_PROFILE_PID=""
fi

if [[ "$CAPTURE_HEAP" == true && "$want_pprof" == true ]]; then
    HEAP_PROFILE_FILE="${prefix}-heap-profile.pb.gz"
    HEAP_PROFILE_LOG="${prefix}-heap-profile.log"
    rm -f "$HEAP_PROFILE_FILE" "$HEAP_PROFILE_LOG"
    capture_heap_profile "$HEAP_PROFILE_FILE" "$HEAP_PROFILE_LOG" || true
fi

if [[ "$pprof_captured" == true && -n "$PPROF_TOP_BIN" && -x "$PPROF_TOP_BIN" ]]; then
    CPU_PROFILE_TOP="${prefix}-cpu-profile-top.txt"
    "$PPROF_TOP_BIN" --input "$CPU_PROFILE_FILE" --top "$TOP_N" >"$CPU_PROFILE_TOP"
fi

if [[ "$want_perf" == true ]]; then
    perf_data_file="${prefix}-perf.data"
    if [[ -f "$perf_data_file" ]]; then
        perf report --stdio --call-graph none --no-children --sort symbol --percent-limit 1 \
            -i "$perf_data_file" >"${prefix}-perf-report.txt" 2>/dev/null || true
    fi
fi

write_hunt_summary \
    "$summary_json" \
    "$threads" \
    "$clients" \
    "$want_perf" \
    "$want_pprof" \
    "$want_perf" \
    "$pprof_captured" \
    "$prefix"

log "Summary: ${HUNT_SUMMARY_FILE}"
if [[ "$pprof_captured" == true ]]; then
    log "CPU profile: ${CPU_PROFILE_FILE}"
fi
