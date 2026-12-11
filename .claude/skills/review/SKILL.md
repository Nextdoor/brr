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

### 5. Review for Issues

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

### 6. Produce the Report

Output findings as a structured report. Group by file, then by severity.

#### Severity Levels

| Severity | Meaning | Examples |
|----------|---------|---------|
| **blocker** | Must fix before merge. Correctness bug, data loss risk, or security issue. | Logic error causing wrong results, unhandled error that panics in production, race condition |
| **warning** | Should fix or explicitly justify. Risk to quality, performance, or maintainability. | Missing test for new behavior, `.unwrap()` in non-test code, unbounded allocation |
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

**No false positives over no false negatives.** It's better to miss a nit than to
flag correct code as a blocker. If you're unsure whether something is an issue,
downgrade the severity or skip it.

**Don't review what didn't change.** The scope is the diff. Pre-existing issues
in unchanged code are out of scope unless the changes make them worse.
