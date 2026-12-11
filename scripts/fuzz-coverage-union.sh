#!/usr/bin/env bash
# Produce a per-crate *union* coverage report from the per-target coverage
# artifacts the nightly fuzz legs upload (fuzz-coverage-<crate>--<target>/,
# each holding that target's merged coverage.profdata and its instrumented
# covbin-<target> binary).
#
# The per-target tables in each leg's summary answer "where does this target
# plateau?"; this report answers "what does the night's fuzzing reach in
# total?". A per-target TOTAL is diluted by every module the target never aims
# at, so a crate with several narrow targets reads far worse than its actual
# combined reach — the union is the number to watch when deciding where new
# targets are needed.
#
# llvm-cov accepts additional binaries via -object and de-duplicates identical
# function records across them, so the union is simply: merge every target's
# profdata into one profile, then report against every target's binary at
# once, scoped to the crate's src/. (The first binary must stay positional —
# with only -object flags, llvm-cov misparses the trailing source path as a
# binary.)
#
# Like fuzz-coverage.sh this is a *report*, never a gate: coverage tooling is
# environment-sensitive, so every failure degrades to a warning and exit 0.
#
# Usage:
#   scripts/fuzz-coverage-union.sh <artifacts_root>
set -uo pipefail

artifacts="${1:?artifacts root (the download-artifact output directory)}"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

warn() { echo "::warning::coverage-union: $*"; }

# Resolve an llvm tool: prefer the dev-shell export (matches `cargo-llvm-cov`),
# then PATH, then the nightly toolchain's sysroot. Mirrors fuzz-coverage.sh.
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

llvm_profdata="$(resolve_tool "${LLVM_PROFDATA:-}" llvm-profdata || true)"
llvm_cov="$(resolve_tool "${LLVM_COV:-}" llvm-cov || true)"
if [[ -z "$llvm_profdata" || -z "$llvm_cov" ]]; then
  warn "llvm-profdata/llvm-cov not found (set \$LLVM_PROFDATA/\$LLVM_COV) — skipping"
  exit 0
fi

shopt -s nullglob

mapfile -t crates < <(
  for d in "$artifacts"/fuzz-coverage-*--*/; do
    b="$(basename "$d")"
    b="${b#fuzz-coverage-}"
    echo "${b%%--*}"
  done | sort -u
)
if [[ ${#crates[@]} -eq 0 ]]; then
  warn "no fuzz-coverage-* artifacts under ${artifacts} — nothing to report"
  exit 0
fi

# Scope each report to the crate-under-test's own sources, exactly as
# fuzz-coverage.sh does for the per-target tables (see the rationale there).
ignore='(/rustc/|/\.cargo/|/registry/|/fuzz/)'

for crate in "${crates[@]}"; do
  echo "::group::Union coverage for ${crate}"
  profs=()
  bins=()
  for d in "$artifacts"/fuzz-coverage-"${crate}"--*/; do
    [[ -f "${d}coverage.profdata" ]] && profs+=("${d}coverage.profdata")
    for bin in "${d}"covbin-*; do
      bins+=("$bin")
    done
  done
  if [[ ${#profs[@]} -eq 0 || ${#bins[@]} -eq 0 ]]; then
    warn "crate ${crate}: no usable profile/binary pairs — skipping"
    echo "::endgroup::"
    continue
  fi

  merged="${artifacts}/${crate}-union.profdata"
  errlog="${artifacts}/${crate}-union.stderr"
  if ! "$llvm_profdata" merge -sparse "${profs[@]}" -o "$merged" 2>"$errlog"; then
    warn "crate ${crate}: union profdata merge failed: $(tail -c 300 "$errlog" 2>/dev/null)"
    echo "::endgroup::"
    continue
  fi

  extra_objs=()
  for bin in "${bins[@]:1}"; do
    extra_objs+=(-object "$bin")
  done
  if ! report="$("$llvm_cov" report "${bins[0]}" \
    ${extra_objs[@]+"${extra_objs[@]}"} \
    -instr-profile="$merged" \
    -ignore-filename-regex="$ignore" \
    "${root}/crates/${crate}/src" 2>"$errlog")"; then
    warn "crate ${crate}: llvm-cov report failed: $(tail -c 300 "$errlog" 2>/dev/null)"
    echo "::endgroup::"
    continue
  fi

  echo "Union coverage for ${crate} across ${#bins[@]} target(s):"
  echo "$report"

  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    {
      echo "### Fuzz coverage union — \`${crate}\` (${#bins[@]} targets)"
      echo ""
      echo '```'
      echo "$report"
      echo '```'
    } >> "$GITHUB_STEP_SUMMARY"
  fi

  total="$(echo "$report" | awk '/^TOTAL/ {print}')"
  [[ -n "$total" ]] && echo "UNION TOTAL ${crate}: ${total}"
  echo "::endgroup::"
done

exit 0
