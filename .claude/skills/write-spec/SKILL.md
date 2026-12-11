---
name: write-spec
description: Write or update a behavioral specification in docs/specs/. Use when adding a new component, changing component behavior, or when the session checklist requires a spec update.
context: fork
allowed-tools:
  - Read
  - Edit
  - Write
  - Glob
  - Grep
  - Agent
---

# Write/Update Specification

This skill writes or updates behavioral specifications for brr components.
Specs live in `docs/specs/` and are the source of truth for what a component
must do, what callers and operators can rely on, and what tradeoffs the system
intentionally makes.

## When to Use This Skill

- Adding a new component that needs a spec
- Changing behavior of an existing component
- Session checklist identifies a spec gap
- A spec is out of date with the implementation

## What a Spec Is

A good spec captures:
- Observable behavior
- Failure handling and boundary conditions
- Important tradeoffs and non-goals
- Interfaces, limits, and status surfaces that callers or operators depend on

A spec is **not**:
- A code walkthrough
- An architecture dump
- An implementation plan
- A file-by-file change list

Read code and tests to learn the behavior. Do not narrate the code back.

## Non-negotiables

- Prefer behavior over structure. Document what happens, not which function,
  file, crate, lock, or data structure makes it happen.
- Keep tradeoffs explicit. If the system chooses stale-over-down, startup
  gating over early readiness, or bounded resources over unlimited throughput,
  say so plainly.
- Only include implementation details when they are part of the external
  contract.
  - Good examples: response fields, error strings, config keys, protocol wire
    formats, exposed lifecycle states.
  - Bad examples: module names, helper types, background task wiring, exact log
    lines, specific library calls.
- If a sentence would become false after a refactor that preserves behavior, it
  probably does not belong.
- If behavior is unclear, mark `[NEEDS CLARIFICATION]` rather than guessing.
- Never put implementation steps or TODO plans in a spec.

## Process

1. Read `docs/overview.md` and the neighboring specs.
2. Read the relevant code and tests to infer the current contract and major
   tradeoffs.
3. Draft around behavior:
   - Purpose
   - Responsibilities
   - Tradeoffs and constraints
   - Interfaces, config, or observability that callers or operators depend on
   - Behavioral scenarios
4. Interview the user about unclear edge cases or policy choices.
5. Finalize the spec and check that each scenario is testable.

## What Belongs

Keep:
- Request and response behavior
- Status and lifecycle states exposed to callers or operators
- Startup, shutdown, readiness, and recovery semantics
- Limits, retries, backpressure, and rejection rules
- Compatibility requirements and configuration that changes behavior
- Important tradeoffs and non-goals

Cut:
- File paths, module graphs, struct and enum listings
- "Architecture" sections that only mirror the code layout
- Step-by-step algorithms unless clients depend on them
- Exact logging strings unless external automation parses them
- Implementation plans, migration plans, or patch instructions
- Hypothetical future behavior

## Section Guidance

Required sections:

```markdown
# [Component Name]

[One sentence describing the component's role.]

## Purpose

[Why this component exists and what problem it solves.]

## Responsibilities

- [Behavioral ownership]
- [Behavioral ownership]

## Tradeoffs and Constraints

- [Important design choice with user/operator impact]
- [Important limit or non-goal]

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| [Concrete situation] | [Observable outcome] |
```

Optional sections when they carry behavioral value:
- `Interfaces` or `Endpoints`
- `Configuration`
- `Observability`
- `Related Documentation`
- `Dependencies`, but only to explain a behavioral boundary or ownership line

Avoid an `Internals` section unless the named states or phases are themselves
exposed and part of the contract.

## Scenario Writing

Scenarios must be concrete and testable.

Good:
| Scenario | Expected Behavior |
|----------|-------------------|
| Startup reaches first successful full reconciliation | Listeners begin accepting traffic |
| A manifest omits a recently queried keyspace | Removal is rejected and current data stays available |
| A client requests a remote-slot key | Server returns `MOVED` before serving data |

Bad:
| Scenario | Expected Behavior |
|----------|-------------------|
| Error handling | Errors are handled properly |
| Performance | System is fast |
| Architecture | Uses a background task |

## Smell Test

Before keeping a sentence, ask:
- Can a caller, operator, or test observe this?
- Would this still be true after an internal refactor?
- Does this explain a requirement, guarantee, limit, or tradeoff?

If the answer is "no" across the board, cut it.

## Edge Case Interview

Ask about edge cases that affect behavior:
- Invalid input
- Dependency failures
- Resource exhaustion
- Concurrent operations
- Startup vs steady-state behavior
- Recovery after failure

Turn the answers into Behavioral Scenarios, not implementation notes.
