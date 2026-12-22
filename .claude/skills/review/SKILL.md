---
name: review
description: Review changed code for bugs, spec compliance, test coverage, and performance risks. Use when preparing a PR for review or when asked to review changes on a branch.
context: fork
allowed-tools:
  - Bash(git:*)
  - Bash(cargo:*)
  - Read
  - Glob
  - Grep
  - Agent
---

# Code Review

This skill reviews the diff of the current branch against its base and produces
a structured report of findings.

## When to Use This Skill

- Before submitting a PR, to catch issues early
- When asked to review changes on a branch
- After making significant changes to verify quality

## Project Focus

Weigh these areas most:

- Valkey/RESP compatibility and client-visible protocol semantics: cluster
  commands, scan behavior, slot ownership, and reply shapes on both RESP2 and
  RESP3.
- SST/RocksDB compatibility: block parsing, checksums, compression,
  tombstones, index handling, and layered reads.
- Manifest parsing, content storage, coordinator reconciliation, keyspace
  updates, S3/file handling, and slot group routing.
- Startup, graceful shutdown, topology refresh, background task lifecycle,
  metrics, and serving availability.
- Helm, deployment, benchmark, integration, fuzz, scripts and docs behavior
  under `charts/`, `tests/`, `scripts/`, and `docs/`.

## Process

### 1. Determine the Diff

Identify what changed on this branch relative to its base:

```bash
# Find the merge base
git merge-base HEAD main

# Get the full diff
git diff $(git merge-base HEAD main)..HEAD

# List changed files
git diff --name-only $(git merge-base HEAD main)..HEAD
```

If there are no changes, report that and stop.

### 2. Read Changed Code in Full

For every changed file, read the **full file** (not just the diff hunks). Review
requires understanding surrounding context — a function that looks correct in
isolation may be wrong given its callers or the module's invariants.

### 3. Check Spec Compliance

For each changed component, look for a corresponding spec in `docs/specs/`. If
one exists:

- Verify that the changes conform to the behavioral scenarios in the spec.
- Flag any behavioral change that isn't reflected in the spec.
- Note if the spec needs updating.

If no spec exists for a significantly changed component, note that as an
informational finding.

### 4. Check Test Coverage

For each behavioral change:

- Search for existing tests that cover the changed behavior.
- Flag behavioral changes that lack test coverage.
- Do NOT flag missing tests for trivial changes (formatting, comments, renames).

### 5. Check Test Strength

A test that also passes on a wrong implementation gives false confidence.
For each new or changed assertion, test helper, parser, comparator or
allow-list, name a plausible wrong implementation that would still pass it.
Flag any that:

- Accepts more than the protocol allows, or drops type information (a map
  read as a flat array, `_` read as `$-1`, a key compared as decoded text).
- Compares only part of what it claims to check.
- Uses a probe whose result is the same in the states under test (`+PONG`
  is the same on RESP2 and RESP3, so it cannot show which one a connection
  uses).
- Skips a boundary: integer limits, empty and absent values, the final line
  or element, every protocol version.
- Excuses more than the exact case it is meant to (an allow-list pattern
  that one match anywhere keeps alive).

### 6. Check Scripts and CI

For changed scripts, workflows and test harnesses, flag:

- Fixed ports, container names and paths shared between runs.
- Destructive commands that could reach something the run didn't create.
- Setup whose result isn't checked.
- Network calls or external commands without timeouts.
- Outputs one step can inherit from another (a report file a later step
  reads without the earlier step clearing it).

### 7. Check for Stale References

For each changed behavior or renamed item, search `docs/specs/`,
`docs/development/`, comments and test names for the old behavior or name,
and flag every place that still describes it.

### 8. Review for Issues

Examine the diff for:

**Correctness**
- Logic errors, off-by-one mistakes, wrong comparisons
- Unhandled error paths or silenced errors
- Race conditions or shared mutable state without synchronization
- Resource leaks (files, connections, locks not released on all paths)

**Safety (Rust-specific)**
- New `unsafe` blocks — each must be justified
- `.unwrap()` or `.expect()` on fallible operations in non-test code
- Unbounded allocations (e.g., collecting an iterator of unknown size)
- Suppressed compiler warnings. Rust warnings are elevated to errors in
  CI, so any new `#[allow(dead_code)]`, `#[allow(unused_*)]`, `_var`
  rename, `let _ = ...` discard, or other suppression is a flag-worthy
  workaround unless the suppression is justified inline (FFI, generated
  code, intentionally-staged-for-a-pending-consumer). Default behavior is
  to delete the dead code instead — silenced warnings let dead code
  accumulate the same way an ignored test does.

**Performance & Availability**
- Hot-path changes that add allocations, syscalls, or lock contention
- Changes to timeout, retry, or backpressure logic
- New blocking operations in async contexts
- Changes that could increase memory usage or latency under load

**API & Contract**
- Breaking changes to public APIs or wire formats
- Changed semantics of existing functions without updating callers
- New configuration knobs without defaults or validation

### 9. Produce the Report

Output findings as a structured report. Group by file, then by severity.

#### Severity Levels

| Severity | Meaning | Examples |
|----------|---------|---------|
| **blocker** | Must fix before merge. Correctness bug, data loss risk, or security issue. | Logic error causing wrong results, unhandled error that panics in production, race condition |
| **warning** | Should fix or explicitly justify. Risk to quality, performance, or maintainability. | Missing test for new behavior, a test that also passes on a wrong implementation, `.unwrap()` in non-test code, unbounded allocation |
| **nit** | Optional improvement. Style, naming, or minor clarity issues. | Misleading variable name, unnecessary clone, verbose match that could be if-let |
| **info** | Not a problem. Context, observations, or suggestions for future work. | Spec may need updating, related code elsewhere could benefit from same change |

#### Report Format

```
## Review: <branch-name>

**Files changed:** <count>
**Commits:** <count>

### Summary

<2-3 sentence overview of what the changes do and the overall assessment.>

### Findings

#### `path/to/file.rs`

- **blocker**: <description of the issue>
  Line <N>: <relevant code snippet>
  Suggestion: <how to fix>

- **warning**: <description>
  Line <N>: <snippet>

#### `path/to/other_file.rs`

- **nit**: <description>
  Line <N>: <snippet>

### Spec Compliance

<Status of spec compliance for changed components. Either "all changes conform"
or list specific gaps.>

### Test Coverage

<Status of test coverage for behavioral changes. Either "all behavioral changes
are covered" or list specific gaps.>

### Performance & Availability Risks

<Either "no risks identified" or describe specific concerns with reasoning.>
```

## Principles

**Read before judging.** Always read the full file and surrounding context. A
change that looks wrong in the diff may be correct given the broader module.

**Be specific.** Every finding must reference a line number and include enough
context to understand the issue without re-reading the diff.

**Severity must be earned.** Only use "blocker" for genuine correctness or safety
issues. Style preferences are nits, not warnings.

**No false positives over no false negatives, for blockers.** It's better to
miss a nit than to flag correct code as a blocker. If you're unsure whether
something is a blocker, downgrade the severity. This does not apply to test
strength: a plausible gap in what a test checks is reported as a warning,
not skipped.

**Respect stated scope, but not over the diff.** If the PR description has a
Scope section that explicitly puts an area out of scope, skip findings about
that area only where the diff does not change its behavior. A finding about
behavior the diff changes is always reported, whatever the Scope section says
(a PR that declares RESP3 out of scope but changes a serializer RESP3 shares
still gets RESP3 findings); and say so if the stated scope is itself wrong
or unsafe.

**Don't review what didn't change.** The scope is the diff. Pre-existing issues
in unchanged code are out of scope unless the changes make them worse.
