#!/usr/bin/env bash
#
# Fail unless every non-test source file containing `unsafe` is listed in
# scripts/miri-unsafe.txt, either as covered by a scripts/miri.sh suite or as
# excluded with a reason. Also fails on stale entries (file gone, no longer
# unsafe, or naming a suite that does not exist), so the list stays accurate.
#
# "Non-test" means crates/*/src, minus tests.rs / tests/ modules and the
# test-support modules; integration tests and benches live outside src and are
# not scanned. Git's `*` matches `/`, so fuzz harness libraries
# (crates/*/fuzz/src) are scanned too.
#
# The scan is textual: it drops whole-line `//` comments, strips the
# `unsafe_code` lint name, and looks for the word `unsafe` in what remains.
# Trailing comments, block comments, and string literals are left in place,
# which can only cause a false positive (a file that must be listed or
# reworded), never hide real unsafe code. (Stripping trailing comments would
# misread a "//" inside a string literal and hide the rest of the line.)

set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

list=scripts/miri-unsafe.txt

# Files whose code (whole-line comments and the `unsafe_code` lint name
# removed) contains the `unsafe` keyword.
actual=$(
    git ls-files 'crates/*/src/*.rs' 'crates/*/src/**/*.rs' |
        grep -vE '(^|/)tests(\.rs|/)|/test_support\.rs$|/testutil(\.rs|/)' |
        while read -r f; do
            code=$(sed -E '/^[[:space:]]*\/\//d; s/\bunsafe_code\b//g' "$f")
            if grep -qw unsafe <<<"$code"; then
                echo "$f"
            fi
        done | sort
)

suites=$(scripts/miri.sh --list)
errors=()
listed=()

while read -r path status reason; do
    [[ -z "$path" || "$path" == \#* ]] && continue
    listed+=("$path")
    case "$status" in
        excluded)
            [[ -n "${reason// /}" ]] ||
                errors+=("$path: 'excluded' needs a reason (what stops Miri from running it)")
            ;;
        miri:*)
            grep -qxF "${status#miri:}" <<<"$suites" ||
                errors+=("$path: unknown Miri suite '${status#miri:}' (scripts/miri.sh --list)")
            ;;
        *) errors+=("$path: status must be 'miri:<suite>' or 'excluded', got '$status'") ;;
    esac
    grep -qxF "$path" <<<"$actual" ||
        errors+=("$path: listed but contains no unsafe code (or no longer exists); remove the entry")
done <"$list"

while read -r f; do
    [[ -z "$f" ]] && continue
    grep -qxF "$f" < <(printf '%s\n' "${listed[@]}") ||
        errors+=("$f: contains unsafe code but is not listed; add a 'miri:<suite>' entry with tests Miri runs, or 'excluded' with the reason")
done <<<"$actual"

if ((${#errors[@]} > 0)); then
    echo "error: $list is out of date:" >&2
    printf '  %s\n' "${errors[@]}" >&2
    exit 1
fi
