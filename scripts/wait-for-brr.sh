#!/usr/bin/env bash
#
# Wait for a running BRR instance to report startup readiness.
#
# Usage:
#   ./scripts/wait-for-brr.sh [--url URL] [--timeout SECONDS] [--interval SECONDS]
#

set -euo pipefail

URL="http://127.0.0.1:8080/startup"
TIMEOUT_SECS=600
INTERVAL_SECS=2
PID=""

usage() {
    cat <<'EOF'
Usage: wait-for-brr.sh [OPTIONS]

Options:
  --url URL          Startup probe URL (default: http://127.0.0.1:8080/startup)
  --pid PID          Fail early if this process exits before startup is ready
  --timeout SECONDS  Total wait timeout in seconds (default: 600)
  --interval SECONDS Poll interval in seconds (default: 2)
  --help             Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --url)
            URL="$2"
            shift 2
            ;;
        --pid)
            PID="$2"
            shift 2
            ;;
        --timeout)
            TIMEOUT_SECS="$2"
            shift 2
            ;;
        --interval)
            INTERVAL_SECS="$2"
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

if ! command -v curl >/dev/null 2>&1; then
    echo "curl is required" >&2
    exit 1
fi

deadline=$((SECONDS + TIMEOUT_SECS))

while (( SECONDS < deadline )); do
    if [[ -n "$PID" ]] && ! kill -0 "$PID" 2>/dev/null; then
        echo "BRR process exited before startup became ready (PID: $PID)" >&2
        exit 1
    fi
    http_code=$(curl -s -o /dev/null -w '%{http_code}' "$URL" 2>/dev/null || echo "000")
    if [[ "$http_code" == "200" ]]; then
        echo "BRR startup ready: $URL"
        exit 0
    fi
    sleep "$INTERVAL_SECS"
done

echo "Timed out waiting for BRR startup readiness at $URL" >&2
exit 1
