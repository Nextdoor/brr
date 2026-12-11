#!/usr/bin/env bash
#
# Parse an LCOV file and produce a per-crate JSON coverage summary.
#
# Usage:
#   coverage-summary.sh <lcov.info>
#
# Output (stdout):
#   { "total": { "lines": N, "hits": N, "pct": N.N },
#     "crates": { "brr-protocol": { ... }, ... } }
#
# Coverage is limited to workspace crate sources under crates/*/src/. Test-only
# files and cfg(test)-guarded items are excluded from the summary so the totals
# reflect production code rather than test scaffolding.

set -euo pipefail

if [ $# -lt 1 ] || [ ! -f "$1" ]; then
    echo "Usage: $0 <lcov.info>" >&2
    exit 1
fi

LCOV_FILE="$1"

python3 - "$LCOV_FILE" <<'PY'
import json
import re
import sys
from collections import defaultdict
from pathlib import Path

lcov_path = Path(sys.argv[1]).resolve()

# These files are compiled as part of tests, but they are not production code
# and should not count toward coverage totals.
TEST_ONLY_FILE_PATTERNS = [
    re.compile(r"/src/test[^/]*\.rs$"),
    re.compile(r"/src/.*/test[^/]*\.rs$"),
    re.compile(r"/src/testutil/"),
    re.compile(r"/src/.*/testutil/"),
    re.compile(r"/src/tests/"),
]

# cargo llvm-cov runs tests, which means cfg(test) blocks inside production
# files appear in the LCOV output. Strip those regions when building the stats.
TEST_GUARD_RE = re.compile(
    r'^\s*#\[(?:cfg|cfg_attr)\([^\]]*(?:\btest\b|"test-utils")[^\]]*\)\]\s*$'
)
ATTRIBUTE_RE = re.compile(r"^\s*#\[")
CRATE_RE = re.compile(r"/crates/([^/]+)/src/")
MOD_DECL_TEMPLATE = r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+{name}\s*;\s*$"


def is_workspace_source(path: str) -> str | None:
    match = CRATE_RE.search(path)
    if not match:
        return None
    return match.group(1)


def is_ignored_file(path: str, crate: str) -> bool:
    if "testutil" in crate or "testgen" in crate:
        return True
    return any(pattern.search(path) for pattern in TEST_ONLY_FILE_PATTERNS)


def module_decl_candidates(path: Path) -> tuple[str, list[Path]]:
    if path.name == "mod.rs":
        module_name = path.parent.name
        parent = path.parent.parent
    else:
        module_name = path.stem
        parent = path.parent

    if parent.name == "src":
        candidates = [parent / "lib.rs", parent / "main.rs"]
    else:
        candidates = [parent / "mod.rs", parent.with_suffix(".rs")]

    return module_name, candidates


def is_cfg_test_only_module(path: str) -> bool:
    module_path = Path(path)
    module_name, candidates = module_decl_candidates(module_path)
    decl_re = re.compile(MOD_DECL_TEMPLATE.format(name=re.escape(module_name)))

    for candidate in candidates:
        try:
            lines = candidate.read_text().splitlines()
        except (OSError, UnicodeDecodeError):
            continue

        for i, line in enumerate(lines):
            if not TEST_GUARD_RE.match(line):
                continue

            j = i + 1
            while j < len(lines) and ATTRIBUTE_RE.match(lines[j]):
                j += 1

            if j < len(lines) and decl_re.match(lines[j]):
                return True

    return False


def excluded_lines_for_source(path: str) -> set[int]:
    try:
        lines = Path(path).read_text().splitlines()
    except (OSError, UnicodeDecodeError):
        return set()

    excluded: set[int] = set()
    i = 0
    while i < len(lines):
        if not TEST_GUARD_RE.match(lines[i]):
            i += 1
            continue

        j = i + 1
        while j < len(lines) and ATTRIBUTE_RE.match(lines[j]):
            j += 1

        if j >= len(lines):
            excluded.update(range(i + 1, len(lines) + 1))
            break

        k = j
        brace_depth = 0
        saw_brace = False
        while k < len(lines):
            text = re.sub(r"//.*", "", lines[k])
            brace_depth += text.count("{")
            if "{" in text:
                saw_brace = True
            brace_depth -= text.count("}")

            if saw_brace and brace_depth <= 0:
                k += 1
                break
            if not saw_brace and ";" in text:
                k += 1
                break
            k += 1

        excluded.update(range(i + 1, min(k, len(lines)) + 1))
        i = max(k, i + 1)

    return excluded


excluded_line_cache: dict[str, set[int]] = {}
test_only_module_cache: dict[str, bool] = {}
crate_lines: dict[str, int] = defaultdict(int)
crate_hits: dict[str, int] = defaultdict(int)
current_path: str | None = None
current_crate: str | None = None
current_excluded_lines: set[int] = set()
include_current_file = False

for raw_line in lcov_path.read_text().splitlines():
    if raw_line.startswith("SF:"):
        current_path = raw_line[3:]
        current_crate = is_workspace_source(current_path)
        include_current_file = bool(current_crate) and not is_ignored_file(
            current_path, current_crate
        )
        if include_current_file:
            include_current_file = not test_only_module_cache.setdefault(
                current_path, is_cfg_test_only_module(current_path)
            )
        if include_current_file:
            current_excluded_lines = excluded_line_cache.setdefault(
                current_path, excluded_lines_for_source(current_path)
            )
        else:
            current_excluded_lines = set()
        continue

    if not include_current_file or current_crate is None:
        continue

    if raw_line.startswith("DA:"):
        line_data = raw_line[3:].split(",", 2)
        line_no = int(line_data[0])
        hits = int(line_data[1])
        if line_no in current_excluded_lines:
            continue
        crate_lines[current_crate] += 1
        if hits > 0:
            crate_hits[current_crate] += 1


def pct(hits: int, lines: int) -> float:
    if lines == 0:
        return 0.0
    return round((hits / lines) * 100, 1)


crates = {}
for crate in sorted(crate_lines):
    crates[crate] = {
        "lines": crate_lines[crate],
        "hits": crate_hits[crate],
        "pct": pct(crate_hits[crate], crate_lines[crate]),
    }

total_lines = sum(crate_lines.values())
total_hits = sum(crate_hits.values())

summary = {
    "total": {
        "lines": total_lines,
        "hits": total_hits,
        "pct": pct(total_hits, total_lines),
    },
    "crates": crates,
}

json.dump(summary, sys.stdout, indent=2)
sys.stdout.write("\n")
PY
