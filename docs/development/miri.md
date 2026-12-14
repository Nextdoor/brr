# Miri

[Miri](https://github.com/rust-lang/miri) is an interpreter for Rust's
mid-level IR. It runs the test suite in an abstract machine that checks for
**undefined behavior** that compiles and usually passes native tests:

- out-of-bounds and dangling-pointer accesses, use-after-free, double-free
- reads of uninitialized memory and invalid values (e.g. an out-of-range `bool`)
- violations of pointer aliasing / [Stacked Borrows][sb] and strict provenance
- data races, and some classes of integer/pointer-cast unsoundness

Miri checks the code *and its dependency tree*, so it also exercises the
`unsafe` inside crates like `bytes` along the paths our tests hit.

[sb]: https://github.com/rust-lang/unsafe-code-guidelines/blob/master/wip/stacked-borrows.md

## Scope: what we run under Miri

Miri interprets MIR; it **cannot execute** foreign (C/C++) functions, raw
syscalls, `io_uring`, or real file/network I/O. brr leans heavily on all of
those — RocksDB, the `zstd` C library, the `brr_xxph3_64` C shim, `libc`
syscalls, the compio io_uring runtime — so a blanket `cargo miri test` over the
workspace is not feasible. Worse, Miri **aborts the entire test binary** at the
first unsupported operation, so any unsupported test that *runs* takes the whole
run down with it.

We therefore point Miri at the crates whose value is in pure-Rust binary
parsing, where UB bugs actually hide, plus the hand-written `unsafe` allocators
in crates that are otherwise I/O-bound:

| Crate | What Miri covers | Excluded |
|-------|------------------|----------|
| `brr-protocol` | All of it — RESP2/RESP3 parsing & serialization (lib + integration tests, including the fuzz seed replay) | doctests (unsupported) |
| `brr-sstfile` | The SST parsing core: `block`, `coding` (varints), `internal_key`, `checksum`, `bloom` parsing and both probe formats (the new format hashes with the pure-Rust XXPH3 port in `bloom/xxph3.rs` under Miri, checked natively against the C shim), the `reader`'s short-file rejection in `open` and its `read_raw_block` checks (checksums, compression byte, size and EOF bounds) over an in-memory `BlockReader` plus its index walker and properties parser, the `uring_reader`'s `AlignedBuf` allocator, and the pure `compression` codecs (LZ4/Snappy) — lib unit tests, plus the `block_lookup_alloc` integration test and the fuzz seed replay | the `sync_reader`/`tokio_reader` I/O modules, the individual zstd / RocksDB-fixture / real-I/O tests (below), and the integration tests that build RocksDB fixtures |
| `brr-sstdb` | The flat `SharedIndex` (Eytzinger `lower_bound`, prefix stripping, multi-get dedup), scan-cursor encoding, and the `sst_cache` budget accounting — lib unit tests. `sst_cache` runs as a separate invocation under Tree Borrows with leak checks off: moka's `crossbeam-epoch` 0.9.18 dependency violates Stacked Borrows (`Local::element_of`) and its global collector outlives the test | the four index tests that build RocksDB fixtures, and the integration tests |
| `brr-storage` | Manifest parsing and Maglev shard assignment, slot validation, keyspace state and its transitions, the content-addressed store and update/versioning flows over real temp directories, the coordinator's reconciler and plan types, access checks, config, CPU-limit parsing, util helpers, and the download pipeline's O_DIRECT `AlignedBuf` (`alloc_zeroed` / `from_raw_parts{,_mut}` / `dealloc`) — lib unit tests filtered to those modules, with isolation off for the filesystem and wall clock, plus the manifest parser's fuzz seed replay | the engine, the keyspace store's download / open / verification paths, the coordinator's core loop, and the end-to-end tests (io_uring, object stores, RocksDB fixtures), and individual tests that hard-link files (`linkat`), call `cachestat` or `setpriority`, or are too slow to interpret |
| `brr-metrics` | All lib unit tests: metric catalogs, per-worker accumulators, the underscore-prefix recorder layer, histograms, and the command timer on a `quanta` mock clock | the slot-registry exhaustion test (65,536 registrations; safe code, too slow to interpret) |
| `brr-server` | Config parsing (including Kubernetes resource quantities), topology construction and slot-range tiling, the Kubernetes topology watcher over a `tower-test` mock API server, CLUSTER / INFO / SCAN command rendering and the cluster view, scan cursors, keyspace routing, self-identity, and server phases — lib unit tests filtered to those modules, in two suites (`brr-server`, `brr-server-k8s`) so each CI job stays well under its timeout | the connection and I/O paths (compio, sockets), the coordinator wiring (reads the host's cgroup limits), and the `profiling` feature |

The suites, their filters, and their flags live in `scripts/miri.sh`; CI runs
one job per suite (`.github/workflows/component-miri.yml`), each calling
`scripts/miri.sh <suite>`. Every suite passes `--lib` / `--tests` targets only,
which excludes doctests (Miri does not support them).

## Running Miri locally

`cargo miri` is wired into the Nix dev shell (a wrapped nightly toolchain — see
`flake.nix`), so inside `nix develop` / `direnv`:

```bash
scripts/miri.sh                # every suite, exactly as CI runs them
scripts/miri.sh brr-sstfile    # one suite
scripts/miri.sh --list         # suite names

# A single module or test while iterating:
cargo miri test -p brr-sstfile --lib block::tests
```

Each run's output is also written to `target/miri-logs/<run>.log`.

The first invocation builds Miri's sysroot (a few minutes); later runs are
incremental. Interpretation is ~an order of magnitude slower than native tests —
that is expected.

## Property tests

Keep pure property tests enabled under Miri, but disable Proptest's
filesystem-backed regression persistence for that configuration. Proptest loads
saved regression seeds before generating cases; its default persistence calls
`std::env::current_dir`, which aborts under Miri's default isolation with
`unsupported operation: getcwd not available when isolation is enabled`.

For example, the Bloom partition-routing property test uses:

```rust
#![proptest_config(ProptestConfig {
    cases: if cfg!(miri) { 8 } else { 256 },
    #[cfg(miri)]
    failure_persistence: None,
    ..ProptestConfig::default()
})]
```

The same routing assertions run in both modes. Nested property generators are
expensive to interpret, so this test runs eight generated cases under Miri and
256 natively; its deterministic boundary tests also remain enabled under Miri.
Native runs retain saved regression replay. No isolation override or test
exclusion is needed.

## Excluding tests Miri can't run

When a test reaches FFI, a syscall, or real I/O, it must be kept away from Miri.
Two patterns, both keyed on the `miri` cfg (set automatically under
`cargo miri`):

- **A whole test module is unsupported** — gate its declaration. The pure logic
  it would cover is already exercised elsewhere under Miri (e.g. `block::tests`):

  ```rust
  // io_uring reader tests submit real kernel I/O that Miri can't execute.
  #[cfg(all(test, not(miri)))]
  mod tests;
  ```

  Used for `sync_reader` and `tokio_reader` in `brr-sstfile` — whose test
  modules are *entirely* real file I/O, so there is no pure logic to keep.

- **A few tests in an otherwise-pure module** — ignore them individually so the
  pure tests keep running:

  ```rust
  #[test]
  #[cfg_attr(miri, ignore = "exercises the zstd C library")]
  fn test_zstd_roundtrip() { /* ... */ }
  ```

  Used widely in `brr-sstfile`: the zstd tests in `compression`; the `reader`
  tests that build RocksDB fixtures; and the `uring_reader` tests that do real
  I/O or syscalls. In every case the *pure* logic in the same module — bloom and
  block parsing, the reader's `read_raw_block` checks over an in-memory `BlockReader`, the
  index walker, the properties-block parser, the `AlignedBuf` allocator,
  LZ4/Snappy — stays enabled under Miri.

- **Malformed inputs from the fuzz corpora** — each fuzz target's body lives in
  its fuzz crate's library (`crates/<crate>/fuzz/src/<target>.rs`), and the
  `fuzz_target!` binary is a one-line wrapper. A `tests/fuzz_seed_replay.rs`
  integration test in `brr-protocol`, `brr-sstfile`, and `brr-storage`
  includes those modules by path and runs every committed seed in
  `fuzz/seeds/<target>/` through them, so the parsers see the malformed inputs
  the fuzzers kept, under Miri (and natively under the ordinary test run). The
  replay reads seeds from disk, so it runs with isolation off. Under Miri the
  zstd C library is stubbed to return a decompression error, so zstd seeds
  exercise the error path. New fuzz targets: put the body in the library and
  add a `#[test]` to the crate's replay file.

- **A C dependency on a hot path** — give Miri a pure-Rust equivalent instead
  of ignoring every test that reaches it. The bloom filter's XXPH3 hash goes
  through a C shim in production; under `cfg(miri)` `bloom_hash` uses the Rust
  port in `bloom/xxph3.rs`, which a native test checks against the shim for
  every length class (and golden values check under Miri).

- **A crate whose I/O modules are unsupported** — filter the Miri run to the
  runnable modules instead of annotating every test in the rest. Used for
  `brr-storage`, whose suite in `scripts/miri.sh` lists its modules after `--`
  (libtest takes several filters there) and leaves out the engine, the download
  and open paths, and the coordinator's core loop. When you add a module whose
  tests Miri can run, add it to the list; leave out a module that drives
  io_uring, object stores, or unsupported syscalls throughout, and in a mixed
  module mark the unsupported tests individually with
  `#[cfg_attr(miri, ignore = "...")]` (a missed one aborts the whole job). Give
  new `unsafe` a test in a listed module so the filter picks it up.

This per-test approach is preferred over module gating wherever a module mixes
pure logic with unsupported operations: it keeps the binary-parser and
`unsafe`-heavy code (exactly what Miri is here to check) under the interpreter,
and excludes only the individual tests that can't run.

Because Miri aborts on the first unsupported operation, a *missed* annotation
surfaces loudly as a failed CI run (`unsupported operation: can't call foreign
function ...`) rather than silently — add the appropriate gate to fix it.

## Keeping coverage from eroding

Two checks keep Miri coverage from shrinking silently:

- **Pass-count floors.** Every `run_miri` call in `scripts/miri.sh` names the
  minimum number of tests it must pass, summed over the test binaries it runs.
  Filters are substring matches, so a renamed module matches nothing, and a test
  newly marked `#[cfg_attr(miri, ignore)]` stops running; either drops the count
  below the floor and fails the job. Raise the floor when you add tests Miri
  runs. Lower it only when tests are deleted or truly cannot run under Miri, and
  say why in the commit.
- **Every `unsafe` is accounted for.** `scripts/miri-unsafe.txt` lists each
  non-test source file that contains `unsafe`, as either `miri:<suite>` (the
  suite runs tests that reach it) or `excluded` with the reason Miri cannot run
  it (FFI, syscalls, inline asm). The `unsafe-miri-coverage` prek hook
  (`scripts/check-unsafe-miri.sh`) fails when a file gains `unsafe` without an
  entry, or when an entry goes stale. When you add `unsafe`, prefer adding a test
  a suite runs over an `excluded` entry, and keep excluded code as thin as
  possible.

## CI

`component-miri.yml` runs inside the Nix environment on every PR and on `main`,
as a blocking check (a downstream job `needs: [..., miri]`), mirroring the fuzz
job. A small job reads the suite list from `scripts/miri.sh --list`, then one
job per suite runs in parallel, so wall-clock time tracks the slowest suite
(`brr-sstfile`, roughly 12 minutes of interpretation) rather than the sum. Each
job has a 30-minute timeout, and the run's pass counts and floors appear in the
job summary.
