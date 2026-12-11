#!/usr/bin/env bash
#
# Run memtier sweeps against an already-running BRR instance.
#
# This script is intentionally client-only: it never starts, stops, or mutates
# the BRR process. Optional perf capture can be attached to a known BRR PID for
# one selected sweep point.
#

set -euo pipefail

MODE=""
SCENARIO=""
HOST="127.0.0.1"
PORT=6379
OUTPUT_DIR="."
KEY_PREFIX="bench:"
KEY_MINIMUM=1
KEY_MAXIMUM=""
CONNECTIONS_CSV=""
PIPELINES_CSV=""
FIXED_CONNECTION=""
FIXED_PIPELINE=""
TEST_TIME=30
WARMUP_TIME=10
MAX_THREADS=8
PERF_MODE="none"
BRR_PID=""
PROFILE_CONNECTION=""
PROFILE_PIPELINE=""
WAIT_STARTUP_URL=""
WAIT_TIMEOUT_SECS=600
EXPECTED_DISK_READ_BYTES_PER_OP=""
ASSERT_DISK_OP_RATIO_MIN=""
ASSERT_DISK_OP_RATIO_MAX=""

PERF_STAT_EVENTS="cycles,instructions,cache-references,cache-misses,branch-instructions,branch-misses,task-clock,context-switches,cpu-migrations"

usage() {
    cat <<'EOF'
Usage: memtier-sweep.sh [OPTIONS]

Required:
  --mode MODE             Sweep mode: connection, pipeline, or matrix
  --key-maximum NUM       Highest benchmark key id

Connection mode:
  --connections LIST      Comma-separated connection counts (default: 1,2,4,8,16,32,64,128,256)
  --pipeline NUM          Fixed pipeline depth (default: 1)

Pipeline mode:
  --connection NUM        Fixed connection count (default: 128)
  --pipelines LIST        Comma-separated pipeline depths (default: 1,2,4,8,10,16,32,64)

Matrix mode:
  --connections LIST      Comma-separated connection counts
  --pipelines LIST        Comma-separated pipeline depths

General:
  --scenario NAME         Scenario label written to result JSON
  --host HOST             Target host (default: 127.0.0.1)
  --port PORT             Target port (default: 6379)
  --output-dir DIR        Directory for JSON/log output (default: .)
  --key-prefix PREFIX     Key prefix (default: bench:)
  --key-minimum NUM       Lowest benchmark key id (default: 1)
  --test-time SECONDS     Measurement duration per point (default: 30)
  --warmup-time SECONDS   Warmup duration per point (default: 10)
  --max-threads NUM       Max memtier worker threads (default: 8)
  --wait-startup-url URL  Wait for BRR startup readiness before sweeping
  --wait-timeout SECONDS  Timeout for --wait-startup-url (default: 600)

Optional perf capture:
  --brr-pid PID           Attach profiling and /proc/PID/io sampling to this BRR PID
  --perf MODE             one of: none, stat, record, both (default: none)
  --profile-connections N Profile only this connection count
  --profile-pipeline N    Profile only this pipeline depth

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
    printf '[memtier-sweep] %s\n' "$1"
}

require_tool() {
    if ! command -v "$1" >/dev/null 2>&1; then
        echo "Required tool not found: $1" >&2
        exit 1
    fi
}

parse_csv_list() {
    local csv="$1"
    local -n out_ref="$2"

    out_ref=()
    IFS=',' read -r -a out_ref <<< "$csv"
    if [[ ${#out_ref[@]} -eq 0 ]]; then
        echo "Empty list is not allowed" >&2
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

read_proc_io_field() {
    local pid="$1"
    local field="$2"

    if [[ ! -r "/proc/$pid/io" ]]; then
        return 1
    fi

    awk -v target="$field" '$1 == target ":" { print $2 }' "/proc/$pid/io"
}

float_lt() {
    awk -v lhs="$1" -v rhs="$2" 'BEGIN { exit !((lhs + 0.0) < (rhs + 0.0)) }'
}

float_gt() {
    awk -v lhs="$1" -v rhs="$2" 'BEGIN { exit !((lhs + 0.0) > (rhs + 0.0)) }'
}

record_disk_read_assertion() {
    local summary_json="$1"
    local op_equivalent_reads="$2"
    local measured_ops="$3"
    local op_ratio="$4"
    local passed="$5"

    local tmp_file
    tmp_file=$(mktemp)

    jq \
        --arg expected "$EXPECTED_DISK_READ_BYTES_PER_OP" \
        --arg op_equivalent "$op_equivalent_reads" \
        --arg measured_ops "$measured_ops" \
        --arg op_ratio "$op_ratio" \
        --arg min_ratio "$ASSERT_DISK_OP_RATIO_MIN" \
        --arg max_ratio "$ASSERT_DISK_OP_RATIO_MAX" \
        --argjson passed "$passed" \
        '
        .disk_read_assertion = {
          enabled: true,
          expected_bytes_per_op: ($expected | tonumber),
          actual_read_bytes: .process_io.read_bytes,
          op_equivalent_reads: ($op_equivalent | tonumber),
          measured_ops: ($measured_ops | tonumber),
          op_ratio: ($op_ratio | tonumber),
          min_ratio: (if $min_ratio == "" then null else ($min_ratio | tonumber) end),
          max_ratio: (if $max_ratio == "" then null else ($max_ratio | tonumber) end),
          passed: $passed
        }
        ' "$summary_json" >"$tmp_file"

    mv "$tmp_file" "$summary_json"
}

assert_disk_reads_match_ops() {
    local summary_json="$1"
    local connections="$2"
    local pipeline="$3"

    if [[ -z "$EXPECTED_DISK_READ_BYTES_PER_OP" ]]; then
        return 0
    fi

    local read_bytes measured_ops op_equivalent_reads op_ratio passed
    read_bytes=$(jq -r '.process_io.read_bytes' "$summary_json")
    measured_ops=$(jq -r '.brr.ops_per_sec * .metadata.test_time_secs' "$summary_json")
    op_equivalent_reads=$(awk -v bytes="$read_bytes" -v expected="$EXPECTED_DISK_READ_BYTES_PER_OP" \
        'BEGIN { if (expected <= 0) { print 0 } else { printf "%.6f", bytes / expected } }')
    op_ratio=$(awk -v reads="$op_equivalent_reads" -v ops="$measured_ops" \
        'BEGIN { if (ops <= 0) { print 0 } else { printf "%.6f", reads / ops } }')
    passed=true

    if [[ -n "$ASSERT_DISK_OP_RATIO_MIN" ]] && float_lt "$op_ratio" "$ASSERT_DISK_OP_RATIO_MIN"; then
        passed=false
    fi

    if [[ -n "$ASSERT_DISK_OP_RATIO_MAX" ]] && float_gt "$op_ratio" "$ASSERT_DISK_OP_RATIO_MAX"; then
        passed=false
    fi

    record_disk_read_assertion "$summary_json" "$op_equivalent_reads" "$measured_ops" "$op_ratio" "$passed"

    log "Disk-read check c=${connections} p=${pipeline}: read_bytes=${read_bytes} op_equiv=${op_equivalent_reads} ops=${measured_ops} ratio=${op_ratio}"

    if [[ "$passed" != true ]]; then
        echo "Disk-read assertion failed for c=${connections} p=${pipeline}: ratio=${op_ratio}" >&2
        if [[ -n "$ASSERT_DISK_OP_RATIO_MIN" ]]; then
            echo "Expected ratio >= ${ASSERT_DISK_OP_RATIO_MIN}" >&2
        fi
        if [[ -n "$ASSERT_DISK_OP_RATIO_MAX" ]]; then
            echo "Expected ratio <= ${ASSERT_DISK_OP_RATIO_MAX}" >&2
        fi
        return 1
    fi
}

run_with_timeout() {
    local timeout_secs="$1"
    shift

    if timeout "$timeout_secs" "$@"; then
        return 0
    else
        local exit_code=$?
        if [[ $exit_code -eq 124 ]]; then
            echo "Command timed out after ${timeout_secs}s: $*" >&2
        fi
        return "$exit_code"
    fi
}

cleanup() {
    if [[ -n "${PERF_STAT_PID:-}" ]]; then
        kill -INT "$PERF_STAT_PID" 2>/dev/null || true
    fi
    if [[ -n "${PERF_RECORD_PID:-}" ]]; then
        kill -INT "$PERF_RECORD_PID" 2>/dev/null || true
    fi
}

trap cleanup EXIT

run_memtier() {
    local host="$1"
    local port="$2"
    local threads="$3"
    local clients="$4"
    local pipeline="$5"
    local duration="$6"
    local json_out="$7"
    local log_out="$8"

    local timeout_secs=$((duration + 30))

    local cmd=(
        memtier_benchmark
        -s "$host"
        -p "$port"
        --key-pattern=R:R
        --key-prefix="$KEY_PREFIX"
        --key-minimum="$KEY_MINIMUM"
        --key-maximum="$KEY_MAXIMUM"
        --ratio=0:1
        --pipeline="$pipeline"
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

    run_with_timeout "$timeout_secs" "${cmd[@]}" >>"$log_out" 2>&1
}

start_perf_capture() {
    local pid="$1"
    local duration="$2"
    local prefix="$3"

    PERF_STAT_PID=""
    PERF_RECORD_PID=""
    PERF_STAT_FILE=""
    PERF_DATA_FILE=""
    PERF_SCRIPT_FILE=""

    case "$PERF_MODE" in
        none)
            return
            ;;
        stat|record|both)
            ;;
        *)
            echo "Unknown perf mode: $PERF_MODE" >&2
            exit 1
            ;;
    esac

    require_tool perf

    if [[ "$PERF_MODE" == "stat" || "$PERF_MODE" == "both" ]]; then
        PERF_STAT_FILE="${prefix}-perf-stat.txt"
        perf stat -p "$pid" -e "$PERF_STAT_EVENTS" -o "$PERF_STAT_FILE" -- sleep "$duration" &
        PERF_STAT_PID=$!
    fi

    if [[ "$PERF_MODE" == "record" || "$PERF_MODE" == "both" ]]; then
        PERF_DATA_FILE="${prefix}-perf.data"
        PERF_SCRIPT_FILE="${prefix}-perf-script.txt"
        perf record -p "$pid" -g -F 99 -o "$PERF_DATA_FILE" -- sleep "$duration" &
        PERF_RECORD_PID=$!
    fi

    sleep 1
}

stop_perf_capture() {
    if [[ -n "${PERF_STAT_PID:-}" ]]; then
        kill -INT "$PERF_STAT_PID" 2>/dev/null || true
        wait "$PERF_STAT_PID" 2>/dev/null || true
    fi

    if [[ -n "${PERF_RECORD_PID:-}" ]]; then
        kill -INT "$PERF_RECORD_PID" 2>/dev/null || true
        wait "$PERF_RECORD_PID" 2>/dev/null || true
        if [[ -n "${PERF_DATA_FILE:-}" && -f "${PERF_DATA_FILE:-}" ]]; then
            perf script -i "$PERF_DATA_FILE" >"$PERF_SCRIPT_FILE" 2>/dev/null || true
        fi
    fi
}

profile_matches_point() {
    local connections="$1"
    local pipeline="$2"

    if [[ "$PERF_MODE" == "none" ]]; then
        return 1
    fi

    if [[ -z "$BRR_PID" ]]; then
        echo "--brr-pid is required when --perf is enabled" >&2
        exit 1
    fi

    if [[ -n "$PROFILE_CONNECTION" && "$PROFILE_CONNECTION" != "$connections" ]]; then
        return 1
    fi

    if [[ -n "$PROFILE_PIPELINE" && "$PROFILE_PIPELINE" != "$pipeline" ]]; then
        return 1
    fi

    return 0
}

write_summary_json() {
    local summary_file="$1"
    local scenario="$2"
    local mode="$3"
    local connections="$4"
    local threads="$5"
    local clients="$6"
    local pipeline="$7"
    local raw_json="$8"
    local profiled="$9"
    local process_read_delta="${10}"
    local perf_stat_file="${11}"
    local perf_data_file="${12}"
    local perf_script_file="${13}"

    local ops hits misses avg_lat p50 p99 p999 kb
    local perf_stat_basename="" perf_data_basename="" perf_script_basename=""
    ops=$(jq -r '."ALL STATS".Gets."Ops/sec" // 0' "$raw_json")
    hits=$(jq -r '."ALL STATS".Gets."Hits/sec" // 0' "$raw_json")
    misses=$(jq -r '."ALL STATS".Gets."Misses/sec" // 0' "$raw_json")
    avg_lat=$(jq -r '."ALL STATS".Gets."Average Latency" // 0' "$raw_json")
    p50=$(jq -r '."ALL STATS".Gets."Percentile Latencies"."p50.00" // 0' "$raw_json")
    p99=$(jq -r '."ALL STATS".Gets."Percentile Latencies"."p99.00" // 0' "$raw_json")
    p999=$(jq -r '."ALL STATS".Gets."Percentile Latencies"."p99.90" // 0' "$raw_json")
    kb=$(jq -r '."ALL STATS".Gets."KB/sec" // 0' "$raw_json")

    if [[ -n "$perf_stat_file" ]]; then
        perf_stat_basename=$(basename "$perf_stat_file")
    fi
    if [[ -n "$perf_data_file" ]]; then
        perf_data_basename=$(basename "$perf_data_file")
    fi
    if [[ -n "$perf_script_file" ]]; then
        perf_script_basename=$(basename "$perf_script_file")
    fi

    jq -n \
        --arg timestamp "$(date -Iseconds)" \
        --arg scenario "$scenario" \
        --arg mode "$mode" \
        --arg host "$HOST" \
        --argjson port "$PORT" \
        --argjson key_minimum "$KEY_MINIMUM" \
        --argjson key_maximum "$KEY_MAXIMUM" \
        --arg key_prefix "$KEY_PREFIX" \
        --argjson connections "$connections" \
        --argjson threads "$threads" \
        --argjson clients "$clients" \
        --argjson pipeline "$pipeline" \
        --argjson warmup "$WARMUP_TIME" \
        --argjson test_time "$TEST_TIME" \
        --arg raw_json "$(basename "$raw_json")" \
        --argjson ops "$ops" \
        --argjson hits "$hits" \
        --argjson misses "$misses" \
        --argjson avg_lat "$avg_lat" \
        --argjson p50 "$p50" \
        --argjson p99 "$p99" \
        --argjson p999 "$p999" \
        --argjson kb "$kb" \
        --arg perf_mode "$PERF_MODE" \
        --argjson profiled "$profiled" \
        --argjson process_read_delta "$process_read_delta" \
        --arg perf_stat_file "$perf_stat_basename" \
        --arg perf_data_file "$perf_data_basename" \
        --arg perf_script_file "$perf_script_basename" \
        '
        {
          metadata: {
            timestamp: $timestamp,
            scenario: $scenario,
            sweep_mode: $mode,
            host: $host,
            port: $port,
            key_prefix: $key_prefix,
            key_minimum: $key_minimum,
            key_maximum: $key_maximum,
            connections: $connections,
            threads: $threads,
            clients_per_thread: $clients,
            pipeline_depth: $pipeline,
            warmup_time_secs: $warmup,
            test_time_secs: $test_time,
            raw_memtier_json: $raw_json
          },
          brr: {
            ops_per_sec: $ops,
            hits_per_sec: $hits,
            misses_per_sec: $misses,
            avg_latency_ms: $avg_lat,
            p50_latency_ms: $p50,
            p99_latency_ms: $p99,
            p999_latency_ms: $p999,
            throughput_kb_sec: $kb
          },
          process_io: {
            read_bytes: $process_read_delta,
            estimated_4k_reads: ($process_read_delta / 4096 | floor)
          },
          profile: {
            enabled: ($perf_mode != "none"),
            captured: $profiled,
            mode: (if $profiled then $perf_mode else "none" end),
            perf_stat_file: (if $perf_stat_file == "" then null else $perf_stat_file end),
            perf_data_file: (if $perf_data_file == "" then null else $perf_data_file end),
            perf_script_file: (if $perf_script_file == "" then null else $perf_script_file end)
          }
        }
        ' >"$summary_file"
}

wait_for_startup() {
    if [[ -z "$WAIT_STARTUP_URL" ]]; then
        return
    fi

    require_tool curl

    local deadline=$((SECONDS + WAIT_TIMEOUT_SECS))
    while (( SECONDS < deadline )); do
        local http_code
        http_code=$(curl -s -o /dev/null -w '%{http_code}' "$WAIT_STARTUP_URL" 2>/dev/null || echo "000")
        if [[ "$http_code" == "200" ]]; then
            return
        fi
        sleep 2
    done

    echo "Timed out waiting for startup readiness at $WAIT_STARTUP_URL" >&2
    exit 1
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --mode)
            MODE="$2"
            shift 2
            ;;
        --scenario)
            SCENARIO="$2"
            shift 2
            ;;
        --host)
            HOST="$2"
            shift 2
            ;;
        --port)
            PORT="$2"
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
            CONNECTIONS_CSV="$2"
            shift 2
            ;;
        --connection)
            FIXED_CONNECTION="$2"
            shift 2
            ;;
        --pipelines)
            PIPELINES_CSV="$2"
            shift 2
            ;;
        --pipeline)
            FIXED_PIPELINE="$2"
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
        --brr-pid)
            BRR_PID="$2"
            shift 2
            ;;
        --perf)
            PERF_MODE="$2"
            shift 2
            ;;
        --profile-connections)
            PROFILE_CONNECTION="$2"
            shift 2
            ;;
        --profile-pipeline)
            PROFILE_PIPELINE="$2"
            shift 2
            ;;
        --wait-startup-url)
            WAIT_STARTUP_URL="$2"
            shift 2
            ;;
        --wait-timeout)
            WAIT_TIMEOUT_SECS="$2"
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

if [[ -z "$MODE" ]]; then
    echo "--mode is required" >&2
    usage >&2
    exit 1
fi

if [[ -z "$KEY_MAXIMUM" ]]; then
    echo "--key-maximum is required" >&2
    usage >&2
    exit 1
fi

if [[ -z "$EXPECTED_DISK_READ_BYTES_PER_OP" && ( -n "$ASSERT_DISK_OP_RATIO_MIN" || -n "$ASSERT_DISK_OP_RATIO_MAX" ) ]]; then
    echo "--expected-disk-read-bytes-per-op is required when disk-read ratio assertions are set" >&2
    exit 1
fi

if [[ -n "$EXPECTED_DISK_READ_BYTES_PER_OP" ]]; then
    if [[ -z "$BRR_PID" ]]; then
        echo "--brr-pid is required when disk-read assertions are enabled" >&2
        exit 1
    fi
fi

case "$MODE" in
    connection)
        if [[ -z "$CONNECTIONS_CSV" ]]; then
            CONNECTIONS_CSV="1,2,4,8,16,32,64,128,256"
        fi
        if [[ -z "$FIXED_PIPELINE" ]]; then
            FIXED_PIPELINE=1
        fi
        [[ -z "$SCENARIO" ]] && SCENARIO="disk-connection-sweep"
        ;;
    pipeline)
        if [[ -z "$FIXED_CONNECTION" ]]; then
            FIXED_CONNECTION=128
        fi
        if [[ -z "$PIPELINES_CSV" ]]; then
            PIPELINES_CSV="1,2,4,8,10,16,32,64"
        fi
        [[ -z "$SCENARIO" ]] && SCENARIO="disk-pipeline-sweep"
        ;;
    matrix)
        [[ -z "$SCENARIO" ]] && SCENARIO="disk-sweep"
        ;;
    *)
        echo "Unknown mode: $MODE" >&2
        exit 1
        ;;
esac

require_tool memtier_benchmark
require_tool jq

mkdir -p "$OUTPUT_DIR"

declare -a CONNECTIONS=()
declare -a PIPELINES=()

case "$MODE" in
    connection)
        parse_csv_list "$CONNECTIONS_CSV" CONNECTIONS
        PIPELINES=("$FIXED_PIPELINE")
        ;;
    pipeline)
        CONNECTIONS=("$FIXED_CONNECTION")
        parse_csv_list "$PIPELINES_CSV" PIPELINES
        ;;
    matrix)
        if [[ -z "$CONNECTIONS_CSV" || -z "$PIPELINES_CSV" ]]; then
            echo "matrix mode requires --connections and --pipelines" >&2
            exit 1
        fi
        parse_csv_list "$CONNECTIONS_CSV" CONNECTIONS
        parse_csv_list "$PIPELINES_CSV" PIPELINES
        ;;
esac

total_points=$(( ${#CONNECTIONS[@]} * ${#PIPELINES[@]} ))

if [[ "$PERF_MODE" != "none" ]]; then
    if [[ -z "$BRR_PID" ]]; then
        echo "--brr-pid is required when --perf is enabled" >&2
        exit 1
    fi

    if (( total_points > 1 )) && [[ -z "$PROFILE_CONNECTION" || -z "$PROFILE_PIPELINE" ]]; then
        echo "Profiling a multi-point sweep requires --profile-connections and --profile-pipeline" >&2
        exit 1
    fi
fi

wait_for_startup

log "Scenario: $SCENARIO"
log "Mode: $MODE"
log "Target: ${HOST}:${PORT}"
log "Output directory: $OUTPUT_DIR"

iter=0
for connections in "${CONNECTIONS[@]}"; do
    threads=$(pick_thread_count "$connections" "$MAX_THREADS")
    clients=$((connections / threads))

    for pipeline in "${PIPELINES[@]}"; do
        iter=$((iter + 1))
        prefix="$OUTPUT_DIR/benchmark-${SCENARIO}-c${connections}-p${pipeline}"
        raw_warmup_json="${prefix}-warmup-raw.json"
        warmup_log="${prefix}-warmup.log"
        raw_bench_json="${prefix}-raw.json"
        bench_log="${prefix}.log"
        summary_json="${prefix}.json"

        log "Sweep point [$iter/$total_points]: c=${connections} p=${pipeline} t=${threads} cpt=${clients}"

        if (( WARMUP_TIME > 0 )); then
            run_memtier "$HOST" "$PORT" "$threads" "$clients" "$pipeline" "$WARMUP_TIME" "$raw_warmup_json" "$warmup_log"
        fi

        profile_captured=false
        perf_stat_file=""
        perf_data_file=""
        perf_script_file=""
        process_read_before=0
        process_read_after=0

        if [[ -n "$BRR_PID" ]]; then
            process_read_before=$(read_proc_io_field "$BRR_PID" read_bytes || echo 0)
        fi

        if profile_matches_point "$connections" "$pipeline"; then
            profile_captured=true
            start_perf_capture "$BRR_PID" "$((TEST_TIME + 5))" "$prefix"
        fi

        run_memtier "$HOST" "$PORT" "$threads" "$clients" "$pipeline" "$TEST_TIME" "$raw_bench_json" "$bench_log"

        if [[ "$profile_captured" == true ]]; then
            stop_perf_capture
            perf_stat_file="${PERF_STAT_FILE:-}"
            perf_data_file="${PERF_DATA_FILE:-}"
            perf_script_file="${PERF_SCRIPT_FILE:-}"
        fi

        if [[ -n "$BRR_PID" ]]; then
            process_read_after=$(read_proc_io_field "$BRR_PID" read_bytes || echo 0)
        fi

        process_read_delta=$((process_read_after - process_read_before))
        if (( process_read_delta < 0 )); then
            process_read_delta=0
        fi

        write_summary_json \
            "$summary_json" \
            "$SCENARIO" \
            "$MODE" \
            "$connections" \
            "$threads" \
            "$clients" \
            "$pipeline" \
            "$raw_bench_json" \
            "$profile_captured" \
            "$process_read_delta" \
            "$perf_stat_file" \
            "$perf_data_file" \
            "$perf_script_file"

        assert_disk_reads_match_ops "$summary_json" "$connections" "$pipeline"

        ops=$(jq -r '.brr.ops_per_sec' "$summary_json")
        p99=$(jq -r '.brr.p99_latency_ms' "$summary_json")
        p999=$(jq -r '.brr.p999_latency_ms' "$summary_json")
        read_mb=$(jq -r '.process_io.read_bytes / 1024 / 1024' "$summary_json")

        log "Result c=${connections} p=${pipeline}: ops/sec=${ops} p99=${p99}ms p99.9=${p999}ms process_read=${read_mb}MB"
    done
done
