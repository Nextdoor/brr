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
| `brr-protocol` | All of it — RESP2/RESP3 parsing & serialization (lib + integration tests) | doctests (unsupported) |
| `brr-sstfile` | The SST parsing core: `block`, `coding` (varints), `internal_key`, `checksum`, `bloom`-block parsing, the `reader`'s sync index-walker + properties-block parser, the `uring_reader`'s `AlignedBuf` allocator, and the pure `compression` codecs (LZ4/Snappy) — lib unit tests | the `sync_reader`/`tokio_reader` I/O modules, the individual FFI-probe / Tokio-runtime / real-I/O tests (below), and the RocksDB-fixture integration tests |
| `brr-storage` | Only the download pipeline's O_DIRECT `AlignedBuf` (`alloc_zeroed` / `from_raw_parts{,_mut}` / `dealloc`) — `keyspace_store::downloader::directio::tests` | everything else: the crate's other tests drive Tokio, the filesystem, and object stores |

The command CI runs (`.github/workflows/component-miri.yml`):

```bash
cargo miri test -p brr-protocol --lib --tests
cargo miri test -p brr-sstfile --lib
cargo miri test -p brr-storage --lib keyspace_store::downloader::directio::tests
```

`--lib`/`--tests` exclude doctests, which Miri does not support.

## Running Miri locally

`cargo miri` is wired into the Nix dev shell (a wrapped nightly toolchain — see
`flake.nix`), so inside `nix develop` / `direnv`:

```bash
# Everything CI runs:
cargo miri test -p brr-protocol --lib --tests
cargo miri test -p brr-sstfile --lib
cargo miri test -p brr-storage --lib keyspace_store::downloader::directio::tests

# A single module or test:
cargo miri test -p brr-sstfile --lib block::tests
```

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

  Used widely in `brr-sstfile`: the zstd tests in `compression`; the `bloom`
  tests whose `may_contain` probes a new-format filter (the FastLocal path
  hashes via the `brr_xxph3_64` C shim); the `reader` tests that drive a Tokio
  runtime or build RocksDB fixtures; and the `uring_reader` tests that do real
  I/O or syscalls. In every case the *pure* logic in the same module — bloom and
  block parsing, the index walker, the properties-block parser, the `AlignedBuf`
  allocator, the legacy probe path, LZ4/Snappy — stays enabled under Miri.

- **A crate whose tests are almost all unsupported** — filter the Miri run to
  the pure module instead of annotating every other test. Used for
  `brr-storage`, where CI passes the `keyspace_store::downloader::directio::tests`
  filter so only the `AlignedBuf` tests run. Keep such modules free of I/O, and
  give new `unsafe` there a test in the same module so the filter picks it up.

This per-test approach is preferred over module gating wherever a module mixes
pure logic with unsupported operations: it keeps the binary-parser and
`unsafe`-heavy code (exactly what Miri is here to check) under the interpreter,
and excludes only the individual tests that can't run.

Because Miri aborts on the first unsupported operation, a *missed* annotation
surfaces loudly as a failed CI run (`unsupported operation: can't call foreign
function ...`) rather than silently — add the appropriate gate to fix it.

## CI

`component-miri.yml` runs inside the Nix environment on every PR and on `main`,
as a blocking check (a downstream job `needs: [..., miri]`), mirroring the fuzz
job. It is scoped to the crates above and completes in roughly 10–15 minutes
(the `brr-sstfile` interpretation alone is ~10 min; the `brr-storage`
`AlignedBuf` tests add well under a minute); the workflow caps it with a
30-minute timeout.
