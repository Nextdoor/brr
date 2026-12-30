# AddressSanitizer

[AddressSanitizer][asan] (ASan) instruments every memory access in the
compiled test binaries and aborts with a report at the first:

- heap out-of-bounds read or write, use-after-free, double-free
- stack/global out-of-bounds along instrumented paths
- memory leak at process exit — [LeakSanitizer][lsan] runs by default

[asan]: https://clang.llvm.org/docs/AddressSanitizer.html
[lsan]: https://clang.llvm.org/docs/LeakSanitizer.html

## Why we run it alongside Miri and fuzzing

Each layer covers what the others cannot:

| Layer | Detection strength | Reach |
|-------|--------------------|-------|
| Miri | Strongest — all UB, including aliasing/provenance | Pure Rust only; no FFI, syscalls, or io_uring |
| Fuzzing (cargo-fuzz builds with ASan) | Memory errors + leaks | Only code reachable from the fuzz entry points |
| **ASan on the test suite** | Memory errors + leaks | **Everything the tests execute — including io_uring and the RocksDB/zstd FFI** |

The io_uring reader (`brr-sstfile/src/uring_reader/`) is the largest
`unsafe` surface in the workspace and is exactly what Miri must skip
(real syscalls) and what no fuzz target drives (buffer lifecycle and
residency logic). ASan is the only sanitizer that reaches it.

The wrapper instruments Rust code. Native C/C++ dependencies are not rebuilt
with ASan instrumentation by this workflow, so executing through their FFI
boundaries does not provide complete coverage of accesses inside those libraries.

ASan does **not** replace Miri: UB that doesn't manifest as a bad memory
access at runtime (aliasing violations, invalid values, provenance bugs)
sails past ASan. Keep pure-Rust parsing under Miri.

## Scope: what CI runs

`component-asan-tests.yml` runs on every PR and `main` push, as a blocking
check, over the server/read-path crates that contain `unsafe` or FFI:

```bash
cargo asan test \
  -p brr-sstfile -p brr-storage -p brr-sstdb -p brr-server -p brr-valkey-loader \
  --lib --tests --target aarch64-unknown-linux-gnu
```

`brr-testgen` also touches FFI (RocksDB) but is offline tooling,
deliberately excluded. `brr-protocol` is pure safe Rust
under the stricter Miri treatment. `--lib --tests` excludes doctests, which
rustdoc cannot build sanitized.

**Custom global allocators are incompatible with ASan.** ASan works by
owning malloc/free; a `#[global_allocator]` like the `brr` binary's jemalloc
bypasses its interceptors and the process segfaults before `main`. The `brr`
bin target sets `test = false` for this reason (its harness held zero tests
— all logic is in the lib, which tests fine under ASan). A future bin with a
custom allocator inside the sanitized crates will hit the same wall: either
keep its harness empty and set `test = false`, or gate the allocator off
under sanitizer builds.

## Running ASan locally

`cargo asan` is wired into the Nix dev shell (a wrapped nightly toolchain
with `-Zsanitizer=address` — see `flake.nix`), so inside `nix develop` /
`direnv`:

```bash
cargo asan test -p brr-sstdb --lib --tests --target aarch64-unknown-linux-gnu
```

The explicit `--target` is required (the wrapper rejects build/test
invocations without it): compiling for an explicit target — even the host
triple — is what keeps build scripts and proc macros unsanitized.

The sanitized build shares no artifacts with your native `target/debug`, so
the first run rebuilds the dependency graph. The wrapper points
`ASAN_SYMBOLIZER_PATH` at the dev shell's `llvm-symbolizer`, so reports name
functions and source lines; set the variable yourself to use another binary.

Note the sanitizer runtime ships only in the *minimal* nightly profile's
host libs (`librustc-nightly_rt.asan.a`); TSan/MSan are not included and
need the `complete` toolchain plus `-Zbuild-std` — the TSan leg does
exactly that, see [tsan.md](tsan.md).

## Leak policy

LeakSanitizer is left **on**: the uring buffer-recycling and residency
logic is exactly where a quiet leak would hide. If LSan flags a test, fix
the leak — even a deliberate `Box::leak` in test code — rather than adding
a suppression; a suppressions file is a last resort for leaks in foreign
libraries we don't control, and must state why inline (same standard as
the warnings policy in `CLAUDE.md`).

The suppressions live in `.lsan-suppressions` at the repo root, and the
`cargo asan` wrapper loads the file through `LSAN_OPTIONS`. Name the foreign
function that leaks, never a whole library, so a leak in brr code that passes
through the same library is still reported. LSan lists the entries that
matched under "Suppressions used"; run with
`LSAN_OPTIONS=suppressions=/dev/null` to see every leak.
