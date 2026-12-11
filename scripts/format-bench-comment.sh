#!/usr/bin/env bash
#
# Format benchmark results as a GitHub PR comment.
#
# Usage:
#   format-bench-comment.sh combined [options] [MEMTIER_JSON...]
#
# Options:
#   --perf-protocol FILE      iai-callgrind protocol output
#   --perf-server FILE        iai-callgrind server output
#   --baseline-dir DIR        memtier baseline directory
#   --coverage FILE           coverage summary JSON
#   --coverage-baseline FILE  baseline coverage JSON (from main)
#   --bottleneck-hunt-summary FILE  summary text from bottleneck-hunt.sh
#
# Outputs markdown to stdout suitable for gh pr comment.

set -euo pipefail

# Clean iai-callgrind text for parsing and display.
#
# Two normalizations, both needed before parse_iai_benchmarks runs:
#   1. Strip ANSI color escape codes (they break display and parsing).
#   2. Convert the Unicode minus sign (U+2212 "−") that iai-callgrind prints in
#      deltas to an ASCII '-'. The summary parser keys off an ASCII '-' to label
#      improved-vs-regressed, so without this a negative (improvement) is misread
#      as a positive (regression) — e.g. a −98.99% improvement renders as
#      "+98.99% (regressed)". LC_ALL=C makes sed match the raw UTF-8 bytes.
strip_ansi() {
    LC_ALL=C sed -e 's/\x1b\[[0-9;]*[a-zA-Z]//g' -e 's/\xe2\x88\x92/-/g'
}

# ─── iai-callgrind formatting ─────────────────────────────────────────────

# Render one section of cleaned iai-callgrind output as a compact code block.
format_iai_section() {
    local title="$1"
    local file="$2"

    echo "#### $title"
    echo ""
    if [ -f "$file" ] && [ -s "$file" ]; then
        echo '```'
        # Show benchmark names and all metric lines (skip compiler/runner noise)
        grep -E '(^\s*\S+::\S+|^\s+(Instructions|Ir|L1|L2|RAM|Total|Estimated))' "$file" || cat "$file"
        echo '```'
    else
        echo "_No results_"
    fi
    echo ""
}

# Build a markdown summary table from one or two iai-callgrind output files.
# Extracts each benchmark's primary metric (Instructions or Total read+write)
# and its change vs baseline.
build_iai_summary() {
    local rows=""

    while [ $# -ge 2 ]; do
        local file="$1"
        local label="$2"
        shift 2
        if [ -f "$file" ] && [ -s "$file" ]; then
            rows+=$(parse_iai_benchmarks "$file" "$label")
        fi
    done

    if [ -z "$rows" ]; then
        return
    fi

    echo "| Benchmark | Instructions | vs main |"
    echo "|:----------|------------:|:--------|"
    echo "$rows"
}

# Parse a cleaned iai-callgrind file and emit one table row per benchmark.
parse_iai_benchmarks() {
    local file="$1"

    local current_bench="" bench_short="" found_metric=false

    while IFS= read -r line; do
        # Benchmark header: contains :: and is not an indented metric line
        if [[ "$line" =~ ^[[:space:]]*([a-zA-Z_0-9]+::){2,} ]] && ! [[ "$line" =~ ^[[:space:]]+(Instructions|Ir|L1|L2|RAM|Total|Estimated) ]]; then
            # Emit previous benchmark if we never found its metric
            if [[ -n "$current_bench" ]] && [[ "$found_metric" == false ]]; then
                echo "| \`$bench_short\` | — | — |"
            fi

            current_bench="$line"
            found_metric=false
            # Extract short name: last :: segment of the group path, or the bench id after space
            if [[ "$line" =~ [[:space:]]([a-zA-Z_0-9]+)(:|[[:space:]]|$) ]]; then
                bench_short="${BASH_REMATCH[1]}"
            else
                local stripped="${line%%[[:space:]]*}"
                bench_short="${stripped##*::}"
            fi
            continue
        fi

        [[ -z "$current_bench" ]] && continue
        [[ "$found_metric" == true ]] && continue

        local metric_name=""
        if [[ "$line" =~ ^[[:space:]]*(Instructions|Ir)[[:space:]]*: ]]; then
            metric_name="Instructions"
        elif [[ "$line" =~ ^[[:space:]]*Total[[:space:]]+read\+write[[:space:]]*: ]]; then
            metric_name="Total r+w"
        else
            continue
        fi

        found_metric=true
        local value_part="${line#*:}"

        local current_val="" delta=""

        if [[ "$value_part" == *"|"* ]]; then
            current_val="${value_part%%|*}"
            current_val=$(echo "$current_val" | tr -d ' ')

            local after_pipe="${value_part#*|}"
            if [[ "$after_pipe" == *"N/A"* ]]; then
                delta="_new_"
            elif [[ "$value_part" == *"("* ]]; then
                local paren="${value_part#*\(}"
                paren="${paren%%\)*}"

                if [[ "$paren" == *"No change"* ]] || [[ "$paren" == *"0.0000%"* ]]; then
                    delta="="
                else
                    local pct_re='[-]?[0-9]+\.?[0-9]*%'
                    if [[ "$paren" =~ $pct_re ]]; then
                        local pct="${BASH_REMATCH[0]}"
                        if [[ "$paren" == *"decrease"* ]] || [[ "$pct" == -* ]]; then
                            delta="${pct}"
                        else
                            delta="+${pct}"
                        fi
                    else
                        delta="$paren"
                    fi
                fi
            fi
        else
            current_val=$(echo "$value_part" | tr -d ' ' | sed 's/(.*//')
            delta="_new_"
        fi

        local indicator=""
        if [[ "$delta" == "=" ]]; then
            indicator="no change"
        elif [[ "$delta" == _* ]]; then
            indicator="$delta"
        elif [[ "$delta" == -* ]]; then
            indicator="$delta (improved)"
        elif [[ "$delta" == +* ]]; then
            local pct_num="${delta%\%}"
            pct_num="${pct_num#+}"
            if command -v bc &>/dev/null && [ "$(echo "$pct_num > 1" | bc 2>/dev/null)" = "1" ]; then
                indicator="$delta (regressed)"
            else
                indicator="$delta"
            fi
        else
            indicator="$delta"
        fi

        echo "| \`$bench_short\` | $current_val | $indicator |"
    done < "$file"

    if [[ -n "$current_bench" ]] && [[ "$found_metric" == false ]]; then
        echo "| \`$bench_short\` | — | — |"
    fi
}

# ─── Benchmark table helpers ─────────────────────────────────────────────

# Format peak RSS in human-readable form from KB value.
format_memory_mb() {
    local kb="$1"
    if [ "$kb" = "0" ] || [ "$kb" = "null" ] || [ -z "$kb" ]; then
        echo "—"
    else
        echo "$(echo "scale=0; $kb / 1024" | bc)MB"
    fi
}

# Format disk I/O from a benchmark JSON file.
format_disk_io() {
    local file="$1"
    local disk_reads mb_read
    disk_reads=$(jq -r '.disk_io.reads_completed // 0' "$file")
    if [ "$disk_reads" != "0" ] && [ "$disk_reads" != "null" ]; then
        mb_read=$(jq -r '.disk_io.mb_read // 0' "$file")
        echo "${mb_read}MB"
    else
        echo "—"
    fi
}

# Format ops/sec with commas.
format_ops() {
    local ops="$1"
    if [ "$ops" = "0" ] || [ -z "$ops" ]; then
        echo "—"
    else
        printf "%'.0f" "$ops" 2>/dev/null || echo "$ops"
    fi
}

# Format ops/sec with an inline delta vs a baseline value: "1,234,567 (+5.2%)"
# If base_ops is 0/empty/null the delta is omitted.
format_ops_delta() {
    local ops="$1" base_ops="${2:-0}"
    local formatted
    formatted=$(format_ops "$ops")
    if [ "$base_ops" = "0" ] || [ -z "$base_ops" ] || [ "$base_ops" = "null" ]; then
        echo "$formatted"
        return
    fi
    local pct
    pct=$(awk "BEGIN { printf \"%.1f\", (($ops - $base_ops) * 100.0 / $base_ops) }")
    if awk "BEGIN { exit !($pct >= 0) }"; then
        echo "${formatted} (+${pct}%)"
    else
        echo "${formatted} (${pct}%)"
    fi
}

# Format latency in ms.
format_latency() {
    local ms="$1"
    if [ "$ms" = "0" ] || [ -z "$ms" ]; then
        echo "—"
    else
        printf "%.2fms" "$ms" 2>/dev/null || echo "${ms}ms"
    fi
}

# Look up the file for a given scenario name in an associative-style list.
# Args: scenario_name file1 file2 ...
# Prints the matching file path, or nothing if not found.
find_scenario_file() {
    local target="$1"
    shift
    local f
    for f in "$@"; do
        local s
        s=$(jq -r '.metadata.scenario // ""' "$f")
        if [ "$s" = "$target" ]; then
            echo "$f"
            return
        fi
    done
}

# ─── Sweep grid table ─────────────────────────────────────────────────────

# Find the file matching a given scenario, connections, and pipeline_depth.
# Args: scenario connections pipeline_depth file1 file2 ...
find_sweep_file() {
    local target_scenario="$1" target_conns="$2" target_pipeline="$3"
    shift 3
    local f
    for f in "$@"; do
        local s conns pipeline
        s=$(jq -r '.metadata.scenario // ""' "$f")
        conns=$(jq -r '.metadata.connections // 0' "$f")
        pipeline=$(jq -r '.metadata.pipeline_depth // 0' "$f")
        if [ "$s" = "$target_scenario" ] && [ "$conns" = "$target_conns" ] && [ "$pipeline" = "$target_pipeline" ]; then
            echo "$f"
            return
        fi
    done
}

format_disk_connection_table() {
    local baseline_dir=""
    local files=()
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --baseline-dir) baseline_dir="$2"; shift 2 ;;
            *)              files+=("$1");      shift   ;;
        esac
    done

    [ ${#files[@]} -eq 0 ] && return

    local baseline_files=()
    if [ -n "$baseline_dir" ] && [ -d "$baseline_dir" ]; then
        while IFS= read -r -d '' f; do
            baseline_files+=("$f")
        done < <(find "$baseline_dir" -name "*.json" -print0 2>/dev/null)
    fi

    echo "### Disk Connection Sweep"
    echo ""
    echo "| Conns | BRR op/s | BRR p99 | BRR p99.9 |"
    echo "|------:|---------:|--------:|----------:|"

    local conns
    for conns in 1 2 4 8 16 32 64 128 256; do
        local file base_file="" ops="—" p99="—" p999="—"
        file=$(find_sweep_file "disk-connection-sweep" "$conns" "1" "${files[@]}")
        if [ ${#baseline_files[@]} -gt 0 ]; then
            base_file=$(find_sweep_file "disk-connection-sweep" "$conns" "1" "${baseline_files[@]}")
        fi
        if [ -n "$file" ]; then
            local cur_ops base_ops=0
            cur_ops=$(jq -r '.brr.ops_per_sec // 0' "$file")
            [ -n "$base_file" ] && base_ops=$(jq -r '.brr.ops_per_sec // 0' "$base_file")
            ops=$(format_ops_delta "$cur_ops" "$base_ops")
            p99=$(format_latency "$(jq -r '.brr.p99_latency_ms // 0' "$file")")
            p999=$(format_latency "$(jq -r '.brr.p999_latency_ms // 0' "$file")")
        fi
        echo "| $conns | $ops | $p99 | $p999 |"
    done
    echo ""
}

format_disk_pipeline_table() {
    local baseline_dir=""
    local files=()
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --baseline-dir) baseline_dir="$2"; shift 2 ;;
            *)              files+=("$1");      shift   ;;
        esac
    done

    [ ${#files[@]} -eq 0 ] && return

    local baseline_files=()
    if [ -n "$baseline_dir" ] && [ -d "$baseline_dir" ]; then
        while IFS= read -r -d '' f; do
            baseline_files+=("$f")
        done < <(find "$baseline_dir" -name "*.json" -print0 2>/dev/null)
    fi

    echo "### Disk Pipeline Sweep"
    echo ""
    echo "| Pipeline | BRR op/s | BRR p99 | BRR p99.9 |"
    echo "|---------:|---------:|--------:|----------:|"

    local pipeline
    for pipeline in 1 2 4 8 10 16 32 64; do
        local file base_file="" ops="—" p99="—" p999="—"
        file=$(find_sweep_file "disk-pipeline-sweep" "128" "$pipeline" "${files[@]}")
        if [ ${#baseline_files[@]} -gt 0 ]; then
            base_file=$(find_sweep_file "disk-pipeline-sweep" "128" "$pipeline" "${baseline_files[@]}")
        fi
        if [ -n "$file" ]; then
            local cur_ops base_ops=0
            cur_ops=$(jq -r '.brr.ops_per_sec // 0' "$file")
            [ -n "$base_file" ] && base_ops=$(jq -r '.brr.ops_per_sec // 0' "$base_file")
            ops=$(format_ops_delta "$cur_ops" "$base_ops")
            p99=$(format_latency "$(jq -r '.brr.p99_latency_ms // 0' "$file")")
            p999=$(format_latency "$(jq -r '.brr.p999_latency_ms // 0' "$file")")
        fi
        echo "| $pipeline | $ops | $p99 | $p999 |"
    done
    echo ""
}

has_complete_disk_sweep() {
    local files=("$@")
    local conns pipeline

    for conns in 1 2 4 8 16 32 64 128 256; do
        if [ -z "$(find_sweep_file "disk-connection-sweep" "$conns" "1" "${files[@]}")" ]; then
            return 1
        fi
    done

    for pipeline in 1 2 4 8 10 16 32 64; do
        if [ -z "$(find_sweep_file "disk-pipeline-sweep" "128" "$pipeline" "${files[@]}")" ]; then
            return 1
        fi
    done

    return 0
}

# ─── Coverage formatting ──────────────────────────────────────────────────

# Format a coverage section from coverage-summary.sh JSON output.
# If a baseline file is provided, shows the delta vs main.
format_coverage_section() {
    local coverage_file="$1"
    local baseline_file="${2:-}"

    if [ ! -f "$coverage_file" ]; then
        return
    fi

    echo "### Coverage"
    echo ""

    if [ -n "$baseline_file" ] && [ -f "$baseline_file" ]; then
        echo "| Crate | Lines | Coverage | vs main |"
        echo "|:------|------:|---------:|:--------|"
    else
        echo "| Crate | Lines | Coverage |"
        echo "|:------|------:|---------:|"
    fi

    local total_lines total_hits total_pct
    total_lines=$(jq -r '.total.lines' "$coverage_file")
    total_hits=$(jq -r '.total.hits' "$coverage_file")
    total_pct=$(jq -r '.total.pct' "$coverage_file")

    local total_delta=""
    if [ -n "$baseline_file" ] && [ -f "$baseline_file" ]; then
        total_delta=$(coverage_delta "$baseline_file" "$coverage_file" ".total.pct")
        echo "| **Total** | $total_hits/$total_lines | ${total_pct}% | $total_delta |"
    else
        echo "| **Total** | $total_hits/$total_lines | ${total_pct}% |"
    fi

    local crates
    crates=$(jq -r '.crates | keys[]' "$coverage_file")

    for crate in $crates; do
        local lines hits pct
        lines=$(jq -r ".crates[\"$crate\"].lines" "$coverage_file")
        hits=$(jq -r ".crates[\"$crate\"].hits" "$coverage_file")
        pct=$(jq -r ".crates[\"$crate\"].pct" "$coverage_file")

        if [ -n "$baseline_file" ] && [ -f "$baseline_file" ]; then
            local delta
            delta=$(coverage_delta "$baseline_file" "$coverage_file" ".crates[\"$crate\"].pct")
            echo "| $crate | $hits/$lines | ${pct}% | $delta |"
        else
            echo "| $crate | $hits/$lines | ${pct}% |"
        fi
    done

    echo ""
}

# Compute the coverage delta between baseline and current for a given jq path.
# Returns a formatted string like "+1.2%", "-0.5%", or "—" if baseline lacks data.
coverage_delta() {
    local baseline_file="$1"
    local current_file="$2"
    local jq_path="$3"

    local base_pct current_pct
    base_pct=$(jq -r "$jq_path // empty" "$baseline_file" 2>/dev/null || true)
    current_pct=$(jq -r "$jq_path // empty" "$current_file" 2>/dev/null || true)

    if [ -z "$base_pct" ] || [ -z "$current_pct" ]; then
        echo "_new_"
        return
    fi

    local diff
    diff=$(awk "BEGIN { printf \"%.1f\", $current_pct - $base_pct }")

    if [ "$diff" = "0.0" ] || [ "$diff" = "-0.0" ]; then
        echo "no change"
    elif awk "BEGIN { exit ($diff > 0) ? 0 : 1 }"; then
        echo "+${diff}%"
    else
        if awk "BEGIN { exit ($diff < -2) ? 0 : 1 }"; then
            echo "${diff}% (regressed)"
        else
            echo "${diff}%"
        fi
    fi
}

# ─── Bottleneck hunt formatting ───────────────────────────────────────────

format_bottleneck_hunt_section() {
    local file="$1"

    [ -f "$file" ] || return

    echo "<details>"
    echo "<summary>Bottleneck Hunt</summary>"
    echo ""
    echo '```'
    cat "$file"
    echo '```'
    echo "</details>"
    echo ""
}

# ─── Combined mode ────────────────────────────────────────────────────────
#
# Single report combining benchmark tables, coverage, and critical-path
# (iai-callgrind) results into one PR comment.

format_combined() {
    local protocol_file="" server_file="" baseline_dir=""
    local coverage_file="" coverage_baseline=""
    local bottleneck_hunt_summary=""
    local memtier_files=()

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --perf-protocol)              protocol_file="$2";            shift 2 ;;
            --perf-server)                server_file="$2";              shift 2 ;;
            --baseline-dir)               baseline_dir="$2";             shift 2 ;;
            --coverage)                   coverage_file="$2";            shift 2 ;;
            --coverage-baseline)          coverage_baseline="$2";        shift 2 ;;
            --bottleneck-hunt-summary)    bottleneck_hunt_summary="$2";  shift 2 ;;
            *)                            memtier_files+=("$1");         shift ;;
        esac
    done

    echo "## Benchmark Report"
    echo ""

    # ── Collect valid memtier files ──
    local real_files=()
    local f
    for f in "${memtier_files[@]}"; do
        [ -f "$f" ] && real_files+=("$f")
    done

    # ── Summary line (representative config: c128-p10) ──
    if [ ${#real_files[@]} -gt 0 ] && has_complete_disk_sweep "${real_files[@]}"; then
        local rep_disk_file
        rep_disk_file=$(find_sweep_file "disk-pipeline-sweep" "128" "10" "${real_files[@]}")
        if [ -n "$rep_disk_file" ]; then
            local brr_ops brr_p99
            brr_ops=$(jq -r '.brr.ops_per_sec // 0' "$rep_disk_file")
            brr_p99=$(jq -r '.brr.p99_latency_ms // 0' "$rep_disk_file")
            echo "At c128/p10 in the disk scenario, BRR delivers **$(format_ops "$brr_ops") op/s** with **$(format_latency "$brr_p99") p99** latency."
            echo ""
        fi

        local disk_args=()
        [ -n "$baseline_dir" ] && disk_args+=(--baseline-dir "$baseline_dir")
        format_disk_connection_table "${disk_args[@]}" "${real_files[@]}"
        format_disk_pipeline_table "${disk_args[@]}" "${real_files[@]}"
    elif [ ${#real_files[@]} -gt 0 ]; then
        echo "_Disk sweep results incomplete; waiting for the full sweep artifact set._"
        echo ""
    fi

    # ── Coverage section ──
    if [ -n "$coverage_file" ] && [ -f "$coverage_file" ]; then
        format_coverage_section "$coverage_file" "$coverage_baseline"
    fi

    # ── Bottleneck hunt section ──
    if [ -n "$bottleneck_hunt_summary" ] && [ -f "$bottleneck_hunt_summary" ]; then
        format_bottleneck_hunt_section "$bottleneck_hunt_summary"
    fi

    # ── Critical path section (iai-callgrind) in collapsible details ──
    local has_perf=false
    if { [ -n "$protocol_file" ] && [ -f "$protocol_file" ]; } || \
       { [ -n "$server_file" ] && [ -f "$server_file" ]; }; then
        has_perf=true
    fi

    if [ "$has_perf" = true ]; then
        local clean_protocol clean_server
        clean_protocol=$(mktemp)
        clean_server=$(mktemp)
        trap "rm -f '$clean_protocol' '$clean_server'" RETURN

        [ -n "$protocol_file" ] && [ -f "$protocol_file" ] && strip_ansi < "$protocol_file" > "$clean_protocol"
        [ -n "$server_file" ] && [ -f "$server_file" ] && strip_ansi < "$server_file" > "$clean_server"

        echo "<details>"
        echo "<summary>Critical Path (iai-callgrind)</summary>"
        echo ""

        local summary
        summary=$(build_iai_summary "$clean_protocol" "Protocol" "$clean_server" "Server")
        if [ -n "$summary" ]; then
            echo "$summary"
            echo ""
        fi

        [ -s "$clean_protocol" ] && format_iai_section "Protocol" "$clean_protocol"
        [ -s "$clean_server" ] && format_iai_section "Server" "$clean_server"
        echo "</details>"
        echo ""
    fi

    # ── Methodology footer ──
    if [ ${#real_files[@]} -gt 0 ]; then
        echo "<details>"
        echo "<summary>Methodology</summary>"
        echo ""
        echo "- **Instance**: ARM64 (i8g family), spot, 16 vCPU"
        echo "- **Storage**: NVMe instance storage (ephemeral)"
        echo "- **Client**: memtier_benchmark (same machine as server)"
        echo "- **Connection sweep**: connections (1, 2, 4, 8, 16, 32, 64, 128, 256) at pipeline=1"
        echo "- **Pipeline sweep**: pipeline (1, 2, 4, 8, 10, 16, 32, 64) at 128 connections"
        echo "- **Disk scenario**: 100x data:index ratio, direct I/O enabled, RocksDB block cache disabled"
        echo "- **Access pattern**: Uniform random (R:R), YCSB-style ~1KB values"
        echo "- **Note**: Same-machine client/server; no IRQ/NUMA pinning on shared spot instances"
        echo ""
        echo "</details>"
        echo ""
    fi

    # If no section had data at all
    local has_data=false
    [ ${#real_files[@]} -gt 0 ] && has_data=true
    [ -n "$coverage_file" ] && [ -f "$coverage_file" ] && has_data=true
    [ -n "$bottleneck_hunt_summary" ] && [ -f "$bottleneck_hunt_summary" ] && has_data=true
    [ "$has_perf" = true ] && has_data=true

    if [ "$has_data" = false ]; then
        echo "_No results available yet. Results will appear after CI jobs complete._"
    fi
}

# ─── Main ─────────────────────────────────────────────────────────────────

if [ $# -lt 1 ] || [ "$1" != "combined" ]; then
    echo "Usage: $0 combined [options] [MEMTIER_JSON...]" >&2
    exit 1
fi

shift
format_combined "$@"
