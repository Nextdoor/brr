#!/usr/bin/env bash
# Produce a coverage summary for one fuzz target against its corpus.
#
# This is the measurement the warm-corpus work (#855) never had: it answers
# "does the corpus actually reach the deep parsing code, and where does each
# target plateau?". It runs after the nightly fuzz session, over the same
# corpus that session restored from the previous night's artifact and grew, so
# the numbers reflect the real accumulated corpus rather than a cold start.
#
# It is a *report*, never a gate. Coverage tooling is environment-sensitive, so
# every failure here degrades to a warning and exit 0 — a missing coverage
# number must never fail a nightly discovery run or mask a real fuzz finding.
#
# ## Why it doesn't just trust `cargo fuzz coverage`
#
# Two reasons, both load-bearing:
#
# 1. Its replay writes every corpus dir's profile to the same fixed file,
#    raw/default-<dir-basename>.profraw — no %p/%m in the pattern. We replay
#    two dirs that are both named <target> (corpus/<target> and
#    seeds/<target>), so the second replay silently clobbered the first and
#    every report measured *seed-only* coverage, never the grown corpus.
#    So we use `cargo fuzz coverage` purely as the builder (handing it an
#    empty corpus dir) and replay the real dirs ourselves, in one process,
#    with a %p profile pattern.
#
# 2. It merges the raw profile with the `llvm-profdata` it expects inside the
#    *nightly* toolchain's sysroot. brr's cargo-fuzz nightly is the `minimal`
#    profile, which ships no llvm-tools, so that internal merge fails. We merge
#    and report ourselves with the llvm-tools the dev shell already exports as
#    `$LLVM_PROFDATA` / `$LLVM_COV` (the same ones `cargo-llvm-cov` uses). They
#    read the nightly's profraw fine.
#
# Usage:
#   scripts/fuzz-coverage.sh <crate> <target> [input_timeout_seconds]
set -uo pipefail

crate="${1:?crate}"
target="${2:?target}"
# Per-input hang budget for the replay, mirroring the fuzz run's -timeout (see
# the fuzz-nightly matrix): without it a pathological input would stall the
# replay for libFuzzer's 1200 s default before aborting it. Either way the trip
# aborts the whole replay (losing this report, not just that input) — the
# budget only bounds how long the loss takes.
input_timeout="${3:-10}"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
crate_dir="${root}/crates/${crate}"
fuzzdir="${crate_dir}/fuzz"
corpus="${fuzzdir}/corpus/${target}"
seeds="${fuzzdir}/seeds/${target}"
covdir="${fuzzdir}/coverage/${target}"
rawdir="${covdir}/raw"
profdata="${covdir}/coverage.profdata"
# llvm-tool stderr is teed here so a failure warning can quote the actual cause
# (toolchain bump, path-layout change, profraw/profdata format skew) instead of a
# generic "failed" — the whole point of this script is to make regressions
# visible, and it exits 0, so the warning is the only trail left in the log.
errlog="${covdir}/llvm-tool.stderr"

warn() { echo "::warning::coverage[${crate}/${target}]: $*"; }

# Resolve an llvm tool: prefer the dev-shell export (matches `cargo-llvm-cov`),
# then PATH, then the nightly toolchain's sysroot (in case a future toolchain
# bundles llvm-tools and the export is gone).
resolve_tool() {  # <env-var-value> <tool-name>
  local from_env="$1" name="$2" cand
  if [[ -n "$from_env" && -x "$from_env" ]]; then echo "$from_env"; return 0; fi
  if cand="$(command -v "$name" 2>/dev/null)"; then echo "$cand"; return 0; fi
  local sysroot
  sysroot="$(rustc --print sysroot 2>/dev/null || true)"
  if [[ -n "$sysroot" ]]; then
    for cand in "$sysroot"/lib/rustlib/*/bin/"$name"; do
      [[ -x "$cand" ]] && { echo "$cand"; return 0; }
    done
  fi
  return 1
}

bail() { warn "$1"; echo "::endgroup::"; exit 0; }

echo "::group::Coverage for ${crate}/${target}"

if [[ -z "$(find "$corpus" "$seeds" -type f 2>/dev/null | head -1)" ]]; then
  bail "no corpus/seed files to measure — skipping"
fi

llvm_profdata="$(resolve_tool "${LLVM_PROFDATA:-}" llvm-profdata || true)"
llvm_cov="$(resolve_tool "${LLVM_COV:-}" llvm-cov || true)"
if [[ -z "$llvm_profdata" || -z "$llvm_cov" ]]; then
  bail "llvm-profdata/llvm-cov not found (set \$LLVM_PROFDATA/\$LLVM_COV) — skipping"
fi

# Build the instrumented binary. `cargo fuzz coverage` has no build-only mode,
# so hand it an empty corpus dir: its replay is a no-op and its internal
# profdata merge failure stays harmless (see header). The real dirs are
# replayed below, where the profile filename is under our control.
emptydir="$(mktemp -d)"
( cd "$crate_dir" && cargo fuzz coverage "$target" "$emptydir" ) || true
rmdir "$emptydir" 2>/dev/null || true

# cargo-fuzz writes the instrumented binary under a doubly-nested
# coverage/<triple> path in the crate's target dir; find it rather than
# hard-coding the triple.
covbin="$(find "${crate_dir}/target" "${root}/target" -type f \
  -path '*/coverage/*/release/'"${target}" 2>/dev/null | head -1)"
if [[ -z "$covbin" ]]; then
  bail "could not locate the instrumented binary for ${target} — skipping"
fi

# Replay corpus + seeds ourselves: one process (-runs=0 executes every input
# once and exits), one %p-patterned profile — immune to the fixed-filename
# clobber and to libFuzzer merge mode's outer/inner processes sharing a file.
# Fuzzing limits mirror scripts/fuzz-nightly.sh: the cumulative-RSS check is
# off (the ASan allocator's ratchet is not a finding) while -malloc_limit_mb
# and -timeout still bound a genuinely pathological input. A crash or timeout
# aborts the replay before the at-exit profile flush, so that night's report is
# lost (the "no raw profile" bail below), not partial — acceptable, because the
# fuzz step already reported the finding itself loudly. -artifact_prefix keeps
# any reproducer the replay writes out of the checkout root.
mkdir -p "$rawdir"
rm -f "$rawdir"/*.profraw
replay_dirs=()
[[ -d "$corpus" ]] && replay_dirs+=("$corpus")
[[ -d "$seeds" ]] && replay_dirs+=("$seeds")
if ! LLVM_PROFILE_FILE="${rawdir}/replay-%p.profraw" \
  "$covbin" -runs=0 -rss_limit_mb=0 -malloc_limit_mb=2048 \
  -timeout="$input_timeout" -artifact_prefix="${covdir}/" \
  "${replay_dirs[@]}"; then
  warn "corpus replay exited non-zero (crashing input?) — expect no coverage report"
fi

if [[ -z "$(find "$rawdir" -name '*.profraw' 2>/dev/null | head -1)" ]]; then
  bail "no raw profile produced under ${rawdir} — skipping"
fi

# Merge the raw profile with the matching llvm-profdata. Tee stderr so a failure
# (e.g. profraw/profdata format skew between the nightly that wrote the profile
# and the tools reading it) is quoted in the warning, not swallowed.
if ! find "$rawdir" -name '*.profraw' -print0 \
  | xargs -0 "$llvm_profdata" merge -sparse -o "$profdata" 2>"$errlog"; then
  bail "llvm-profdata merge failed: $(tail -c 500 "$errlog" 2>/dev/null)"
fi

# Scope the report to the crate-under-test's own sources: restricting to
# `<crate>/src` is what makes the TOTAL a meaningful per-target number, instead
# of one diluted by every untouched file in the binary's dependency closure
# (std, registry deps, sibling workspace crates, the fuzz harness). The
# ignore-regex is belt-and-suspenders for anything that slips through.
ignore='(/rustc/|/\.cargo/|/registry/|/fuzz/)'

# stdout is the report we want; tee stderr to the log so a failure names its
# cause instead of surfacing a bare "report failed".
report="$("$llvm_cov" report "$covbin" \
  -instr-profile="$profdata" \
  -ignore-filename-regex="$ignore" \
  "${crate_dir}/src" 2>"$errlog")" \
  || bail "llvm-cov report failed: $(tail -c 500 "$errlog" 2>/dev/null)"

echo "Coverage summary for ${crate}/${target}:"
echo "$report"

# Surface the full per-file table (and the at-a-glance TOTAL) in the run summary.
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  {
    echo "### Fuzz coverage — \`${crate}/${target}\`"
    echo ""
    echo '```'
    echo "$report"
    echo '```'
  } >> "$GITHUB_STEP_SUMMARY"
fi

total="$(echo "$report" | awk '/^TOTAL/ {print}')"
[[ -n "$total" ]] && echo "TOTAL ${crate}/${target}: ${total}"

# Stage the instrumented binary next to the profdata under a stable name: the
# workflow uploads this pair for the union job (fuzz-coverage-union.sh), and
# llvm-cov needs the binary to interpret the profile. Copied rather than
# referenced because covbin's real path embeds the target triple.
cp -f "$covbin" "${covdir}/covbin-${target}" \
  || warn "failed to stage ${covbin} for the union report"

echo "::endgroup::"
exit 0
