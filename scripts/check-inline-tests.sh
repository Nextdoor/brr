#!/usr/bin/env bash
#
# Fail if any .rs file contains an inline `#[cfg(test)] mod tests { ... }` block.
# Tests live in a sibling `tests.rs` declared via `#[cfg(test)] mod tests;`
# (see e.g. crates/brr-sstfile/src/uring_reader/tests.rs).

set -euo pipefail

if [[ $# -eq 0 ]]; then
    exit 0
fi

bad=()
for f in "$@"; do
    [[ "$f" == *.rs ]] || continue
    [[ -f "$f" ]] || continue
    if awk '
        /^#\[cfg\(test\)\]$/ { armed = 1; next }
        armed && /^mod tests[[:space:]]*\{/ { found = 1 }
        { armed = 0 }
        END { exit !found }
    ' "$f"; then
        bad+=("$f")
    fi
done

if (( ${#bad[@]} > 0 )); then
    cat >&2 <<'EOF'
error: inline `#[cfg(test)] mod tests { ... }` blocks are not allowed.

Move tests into a sibling file and replace the inline block with:

    #[cfg(test)]
    mod tests;

For `foo.rs`, put tests at `foo/tests.rs`. For `lib.rs` / `mod.rs`, put
them at sibling `tests.rs`. See crates/brr-sstfile/src/uring_reader/tests.rs
for an example.

Files with inline test modules:
EOF
    for f in "${bad[@]}"; do
        printf '  %s\n' "$f" >&2
    done
    exit 1
fi
