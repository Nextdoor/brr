#!/usr/bin/env bash
# Generate disk benchmark data for memtier sweeps.
#
# Usage:
#   scripts/generate-bench-data.sh --data-dir /mnt/ephemeral/brr-benchmark \
#       --brr-testgen ./target/release/brr-testgen
#
# Outputs (on stdout, suitable for eval or >> "$GITHUB_ENV"):
#   BENCH_KEYS=<number>
#   BENCH_MANIFEST_DIR=<path to manifests directory>
#   BRR_SERVER_PORT=6389
#   BRR_STARTUP_URL=http://127.0.0.1:8080/startup

set -euo pipefail

DATA_DIR=""
BRR_TESTGEN="./target/release/brr-testgen"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --data-dir) DATA_DIR="$2"; shift 2 ;;
        --brr-testgen) BRR_TESTGEN="$2"; shift 2 ;;
        *) echo "Unknown option: $1" >&2; exit 1 ;;
    esac
done

if [[ -z "$DATA_DIR" ]]; then
    echo "ERROR: --data-dir is required" >&2
    exit 1
fi

DATA_RATIO=20
APPROX_VALUE_BYTES=200
TARGET_INDEX_RESIDENT_BYTES=$((1024 * 1024 * 1024))
KEYS=$((TARGET_INDEX_RESIDENT_BYTES * DATA_RATIO / APPROX_VALUE_BYTES))

LZ4DICT_DIR="$DATA_DIR-lz4dict"

# Redirect testgen stdout to stderr so only the KEY=VALUE lines below
# reach stdout (important when the caller does >> "$GITHUB_ENV").

# Uncompressed dataset
"$BRR_TESTGEN" \
    -o "$DATA_DIR" \
    -n bench \
    -k "$KEYS" \
    -s 1 \
    --seed 42 \
    --value-format ycsb-compressible \
    --value-size 200 \
    --table-layout unpartitioned \
    --skip-expected-data \
    >&2

# LZ4+dict compressed dataset (same keys/values, different SST encoding)
"$BRR_TESTGEN" \
    -o "$LZ4DICT_DIR" \
    -n bench \
    -k "$KEYS" \
    -s 1 \
    --seed 42 \
    --value-format ycsb-compressible \
    --value-size 200 \
    --table-layout unpartitioned \
    --compression lz4 \
    --dict-bytes 16384 \
    --skip-expected-data \
    >&2

echo "BENCH_KEYS=$KEYS"
echo "BENCH_MANIFEST_DIR=$DATA_DIR/manifests"
echo "BENCH_MANIFEST_DIR_LZ4DICT=$LZ4DICT_DIR/manifests"
echo "BRR_SERVER_PORT=6389"
echo "BRR_STARTUP_URL=http://127.0.0.1:8080/startup"
