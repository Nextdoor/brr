#!/usr/bin/env bash
set -u

repo="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"

if ! cd "$repo"; then
  exit 0
fi

emit_context() {
  cat <<'JSON'
{"hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"This repository uses direnv to load its Nix flake. Run repository build, test, cargo, prek, sbt, Kubernetes, and benchmark commands from the git root through `direnv exec . <command>` so they use the configured Nix environment. If a command must run in a subdirectory, use `direnv exec . bash -c 'cd path && <command>'`."}}
JSON
}

emit_warning() {
  cat <<'JSON'
{"systemMessage":"Codex could not load the direnv/Nix development environment. Use `direnv status` and `direnv exec . true` to diagnose before running build or test commands.","hookSpecificOutput":{"hookEventName":"SessionStart","additionalContext":"This repository expects commands to run in the direnv-managed Nix environment. Prefer `direnv exec . <command>` for repository build, test, cargo, prek, sbt, Kubernetes, and benchmark commands; if direnv is unavailable, use `nix develop --command <command>` as a fallback."}}
JSON
}

if ! command -v direnv >/dev/null 2>&1; then
  emit_warning
  exit 0
fi

if [[ ! -f .envrc ]]; then
  emit_context
  exit 0
fi

if ! direnv allow "$repo/.envrc" >&2; then
  emit_warning
  exit 0
fi

if ! direnv exec "$repo" true >&2; then
  emit_warning
  exit 0
fi

emit_context
