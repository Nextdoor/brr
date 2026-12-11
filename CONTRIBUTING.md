# Contributing

## Requirements

- **Never push directly to main** — always use PRs
- Use git-spice for branch management: `gs branch create`, `gs branch submit`

## Getting Started

1. Set up your environment with `direnv` or `nix develop`
2. Build and test your changes
3. Ensure all quality gates pass
4. Submit a PR with clear description

The Rust build expects the libraries and tools from the Nix flake, including RocksDB, clang, OpenSSL, and `prek`.

```bash
# Load the pinned development environment.
direnv allow
# Or, without direnv:
nix develop

# Build all Rust crates.
cargo build --workspace

# Build the main server binary.
cargo build -p brr-server

# Run Rust tests.
cargo test --all-features --workspace
```

The end-to-end integration suite is skipped by `cargo test`; it needs Docker
and runs separately, see [Integration Tests](docs/development/testing.md).

If your shell has not loaded direnv automatically, run individual commands through it:

```bash
direnv exec . cargo build --workspace
direnv exec . cargo test --all-features --workspace
```

## RustRover (Remote SSH Development)

When using RustRover over remote SSH, direnv does not integrate properly with
the IDE, so the toolchain is not picked up from the Nix environment. Instead,
point RustRover at the toolchain shims in `.toolchain-shim/bin`, which wrap
each tool (`cargo`, `rustc`, `clippy-driver`, `rustfmt`, `rust-analyzer`)
through `direnv exec` so they resolve to the correct Nix-provided binaries.

In **Settings → Languages & Frameworks → Rust**, set the toolchain location to
the absolute path of `.toolchain-shim/bin` in your checkout.

## Quality Gates

All checks are defined in `.pre-commit-config.yaml` and enforced by prek:

```bash
# Run all checks (same as CI)
prek run --all-files --hook-stage manual

# Run just the fast checks (pre-commit stage)
prek run --all-files

# Fix formatting
cargo fmt --all
```

## Commit Messages

Focus on the problem being solved and the solution, not file-by-file changes. Note important decisions or behavioral changes.

## Releases and PR Titles

Releases use [Semantic Versioning](https://semver.org/) tags (`vMAJOR.MINOR.PATCH`). Release Drafter keeps a draft release for the next version up to date as PRs merge to main, and picks the version bump from each PR's title, read as a [Conventional Commits](https://www.conventionalcommits.org/) header:

- `feat: ...` bumps the minor version
- `feat!: ...` (any type with `!`) bumps the major version
- anything else, including `fix:`, `chore:`, or a title with no prefix, bumps the patch version

The `breaking`, `feature`, and `enhancement` labels can raise the bump a title gives, never lower it. Each push to main also attaches that commit's Spark producer JARs (`brr-producer-scala<scala>-spark<spark>.jar`) to the draft, because a published release is immutable and cannot take new assets. Wait for the latest `release-drafter` run on main to finish before publishing the draft; a release published with JARs from an older commit fails its release run and has to be superseded by a new release. Publishing the draft releases the Docker image. The rules live in `.github/release-drafter.yml`.

## Documentation

When changing behavior, update the relevant docs:

- **User-facing changes** — update docs in `concepts/`, `operations/`, or `integration/`
- **Internal implementation changes** — update the relevant spec in `docs/specs/`
- **New features** — add or update the appropriate doc section

See the [documentation table](README.md#documentation) for the full structure.
