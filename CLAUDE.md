# brr

## Session Checklist

Before ending a session:

1. Run quality gates: `prek run --hook-stage pre-push --from-ref origin/main --to-ref HEAD`
2. Review changes using `/review` and fix any blockers or warnings
3. Submit PR using `/git-spice`
4. Watch CI on the pushed PR and make sure it passes. If CI fails, fix the issues and push again.

## Quality Gates

All checks are defined in `.pre-commit-config.yaml` and enforced by prek.
Hooks are filtered by file type, so a chart-only change skips the rust and
scala hooks, and a rust-only change skips the scala hook. Use the scoped
commands below for local runs; reserve `--all-files` for full-repo audits.

```bash
# Run the pre-push gate against your branch's diff (scoped to changed files).
# This is what the installed pre-push hook does on `git push`.
prek run --hook-stage pre-push --from-ref origin/main --to-ref HEAD

# Run the pre-commit gate against currently-staged changes.
prek run

# Force-run every hook on every file (matches CI; expensive).
prek run --all-files --hook-stage manual

# Fix formatting
cargo fmt --all
```

## Valkey Golden Replies

Add every new or changed client-visible command to the golden test
(`crates/brr-server/src/resp_protocol_server/tests/valkey_golden.rs`), which
compares brr's replies with replies recorded from real Valkey. Re-record with
`scripts/record-valkey-golden.sh`; see `docs/development/testing.md`.

## Warnings

Rust warnings are elevated to errors in CI. If a warning surfaces, fix
the underlying issue — do not silence it with `#[allow(dead_code)]`,
`#[allow(unused_*)]`, a `_` prefix rename, or a `let _ = ...` discard.
If the code is genuinely unused, delete it. If it's needed by a
pending consumer in the same stack, land both together. Suppression
should be reserved for cases where the lint is wrong (FFI signatures,
generated code) and the reason must be stated inline.

## Git Workflow

**NEVER COMMIT DIRECTLY TO MAIN.** All changes require a branch and PR.

Use `/git-spice` skill for branch and PR management. Key commands:
- `gs bc <name>` - Create branch
- `gs bs` - Submit PR
- `gs ss` - Submit entire stack

## Commit Messages

Focus on the problem being solved and the solution, not file-by-file changes. Note important decisions or behavioral changes.

## PR Descriptions

**DO NOT** include verification checklists, test plans, or "how to verify" sections in PR descriptions.

PR descriptions must:
- **Lead with the goal**: What is this PR trying to achieve and why?
- **Explain the motivation**: What problem does this solve? Why now?
- **Describe the approach**: How does the change achieve the goal? What alternatives were considered?
- **Flag risks**: Call out any impact on performance, availability, or correctness. If none, say so.

Keep it narrative, not mechanical. Write for a reviewer who wants to understand the intent, not check boxes.
