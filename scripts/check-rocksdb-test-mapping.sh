#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MAPPING_FILE="$ROOT_DIR/docs/development/rocksdb-upstream-test-mapping.csv"
ROCKSDB_DIR=""
ROCKSDB_REF="3f51c0a185cd5bf43e7056c8f8010d7375346272"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --rocksdb-dir)
            ROCKSDB_DIR="${2:-}"
            shift 2
            ;;
        --rocksdb-ref)
            ROCKSDB_REF="${2:-}"
            shift 2
            ;;
        *)
            echo "usage: $0 [--rocksdb-dir /path/to/rocksdb] [--rocksdb-ref <git-ref>]" >&2
            exit 1
            ;;
    esac
done

if [[ ! -f "$MAPPING_FILE" ]]; then
    echo "mapping file not found: $MAPPING_FILE" >&2
    exit 1
fi

TMPDIR="$(mktemp -d)"
cleanup() {
    rm -rf "$TMPDIR"
}
trap cleanup EXIT

upstream_source_path() {
    local rel="$1"
    if [[ -n "$ROCKSDB_DIR" ]]; then
        printf '%s\n' "$ROCKSDB_DIR/$rel"
    else
        local dest="$TMPDIR/$rel"
        mkdir -p "$(dirname "$dest")"
        curl -Ls "https://raw.githubusercontent.com/facebook/rocksdb/$ROCKSDB_REF/$rel" -o "$dest"
        printf '%s\n' "$dest"
    fi
}

extract_upstream_tests() {
    local file="$1"
    python3 - "$file" <<'PY'
import pathlib
import re
import sys

text = pathlib.Path(sys.argv[1]).read_text()
pattern = re.compile(
    r'\b(?:TEST|TEST_F|TEST_P|TYPED_TEST|TEST_MT)\s*\(\s*([A-Za-z0-9_]+)\s*,\s*([A-Za-z0-9_]+)\s*\)',
    re.MULTILINE,
)
for suite, test in pattern.findall(text):
    print(f"{suite},{test}")
PY
}

check_local_ref() {
    local ref="$1"
    local path="${ref%%::*}"
    local symbol="${ref##*::}"

    if [[ "$path" == "$symbol" || -z "$path" || -z "$symbol" ]]; then
        echo "invalid local ref: $ref" >&2
        return 1
    fi

    local abs_path="$ROOT_DIR/$path"
    if [[ ! -f "$abs_path" ]]; then
        echo "missing local file: $path" >&2
        return 1
    fi

    if ! rg -q "fn[[:space:]]+$symbol\\b" "$abs_path"; then
        echo "missing local symbol: $ref" >&2
        return 1
    fi
}

declare -A tracked_files=()
declare -A tracked_suites=()
declare -A mapped_tests=()

while IFS=, read -r upstream_file upstream_suite upstream_test status local_refs notes; do
    [[ -z "$upstream_file" ]] && continue

    tracked_files["$upstream_file"]=1
    tracked_suites["$upstream_file::$upstream_suite"]=1
    mapped_tests["$upstream_file::$upstream_suite::$upstream_test"]=1

    upstream_path="$(upstream_source_path "$upstream_file")"
    if [[ ! -f "$upstream_path" ]]; then
        echo "missing upstream file: $upstream_file" >&2
        exit 1
    fi

    if ! extract_upstream_tests "$upstream_path" | grep -Fxq "$upstream_suite,$upstream_test"; then
        echo "missing upstream test mapping target: $upstream_file::$upstream_suite::$upstream_test" >&2
        exit 1
    fi

    case "$status" in
        covered|partial)
            if [[ -z "$local_refs" ]]; then
                echo "status '$status' requires local refs: $upstream_file::$upstream_suite::$upstream_test" >&2
                exit 1
            fi
            IFS=';' read -ra refs <<< "$local_refs"
            for ref in "${refs[@]}"; do
                check_local_ref "$ref"
            done
            ;;
        gap|n/a)
            ;;
        *)
            echo "unknown status '$status' for $upstream_file::$upstream_suite::$upstream_test" >&2
            exit 1
            ;;
    esac
done < <(tail -n +2 "$MAPPING_FILE")

while IFS=, read -r upstream_file _; do
    [[ "$upstream_file" == "upstream_file" ]] && continue
    [[ -n "$upstream_file" ]] && tracked_files["$upstream_file"]=1
done < "$MAPPING_FILE"

for upstream_file in "${!tracked_files[@]}"; do
    upstream_path="$(upstream_source_path "$upstream_file")"
    while IFS=, read -r suite_name test_name; do
        [[ -z "$suite_name" || -z "$test_name" ]] && continue
        if [[ -z "${tracked_suites["$upstream_file::$suite_name"]:-}" ]]; then
            continue
        fi
        if [[ -z "${mapped_tests["$upstream_file::$suite_name::$test_name"]:-}" ]]; then
            echo "unmapped upstream test: $upstream_file::$suite_name::$test_name" >&2
            exit 1
        fi
    done < <(extract_upstream_tests "$upstream_path")
done

echo "rocksdb upstream test mapping is consistent"
