# ThreadSanitizer

[ThreadSanitizer][tsan] (TSan) instruments every memory access and
synchronization operation in the compiled test binaries and reports **data
races**: two threads touching the same location without a happens-before
edge, at least one of them writing.

[tsan]: https://clang.llvm.org/docs/ThreadSanitizer.html

## Why a separate leg

Races are the one bug class nothing else in CI detects:

- **Miri** detects data races, but cannot execute these tests — the
  threading and runtime code is raw syscalls (`sched_setaffinity`,
  `ioprio_set`, `/proc/self/task`) and FFI, exactly what Miri must skip.
- **ASan** ([asan.md](asan.md)) does not detect races at all — it checks
  memory errors. TSan and ASan cannot be combined in one build, so they run
  as separate legs.
- **Native tests** only catch a race when it happens to corrupt an
  assertion's result on that run.

TSan finds the race whenever the two conflicting accesses *execute*, even
if the interleaving happens to produce the right answer — which is what
makes it useful for code that passes natively a thousand times.

## Scope: what CI runs

`component-tsan-tests.yml` runs on every PR and `main` push, as a blocking
check, over the two crates containing the thread-management `unsafe` —
`brr-server` (`src/threading`: CPU pinning, the data-plane thread
launcher, the pin-after-reconcile transition) and `brr-storage`
(`src/runtime`: thread deprioritization) — plus everything
else their test suites exercise: Tokio runtimes, the reconcile coordinator,
server startup/shutdown.

Before those suites, it runs the `brr-sstfile` mmap-reclaimer unit tests in an
explicit step with suppressions disabled. A four-worker test repeatedly hands
off private mappings to the real background reclaim loop while reading live
replacement mappings, awaits independent completion fences, and verifies
shutdown after the final worker/queued owner is released. The module also
covers cancelled fences, receiver failure and worker-local descriptor closure.
The storage suite includes the real two-compio-worker coordinator integration
test that verifies new reads proceed before retirement and GC complete.

```bash
TSAN_OPTIONS=suppressions=/dev/null cargo tsan test -p brr-sstfile --lib \
  mmap_reclaimer::tests --target aarch64-unknown-linux-gnu
cargo tsan test -p brr-server -p brr-storage \
  --lib --tests --target aarch64-unknown-linux-gnu
```

The scope is deliberately narrower than ASan's five full crates: TSan runs
tests at a 5–15× slowdown and rebuilds std from source. Outside the focused
reclaimer module, `brr-sstfile`, `brr-sstdb` and `brr-valkey-loader` get their
concurrency exercised transitively through the server/storage tests.

## `-Zbuild-std`: why TSan needs std instrumented

TSan reasons about happens-before edges, so it must see **every**
synchronization operation. A prebuilt (uninstrumented) std would hide the
edges inside `Mutex`, `mpsc`, `Arc` drops, etc., producing false races
around perfectly synchronized code. `cargo tsan` therefore injects
`-Zbuild-std` (recompiling std with instrumentation) into every build-ish
invocation — this needs the `rust-src` component, and the TSan runtime only
ships in the *complete* nightly profile, so the wrapper uses a
complete-profile toolchain like Miri's rather than ASan's minimal one (see
`flake.nix`).

The C/C++ at the FFI edge (including RocksDB, zstd, and OpenSSL) stays
uninstrumented in this job. Races contained inside it are
invisible (false negatives), and synchronization it performs through native
atomics is invisible too, which can surface as a *false positive* on
the Rust side of the boundary. Triage any report near the FFI edge before
suppressing it — a "false positive" at the RocksDB boundary can also be a
real cross-language race.

## Suppressions

`cargo tsan` auto-loads `.tsan-suppressions` from the repo root unless
`TSAN_OPTIONS` already contains a `suppressions=` option. Each entry records
the evidence for a verified false positive.

`race:tokio::runtime::io` covers a false-positive family in test
binaries that run the uring data plane in-process. TSan models
fd-mediated synchronization (`epoll_ctl` → `epoll_wait`) through libc
interceptors, but io_uring does fd lifecycle work (accept, close) as
submission-queue entries with no libc call — so compio churns fd numbers
invisibly to TSan, corrupting the per-fd happens-before bookkeeping
behind the co-resident tokio runtime's epoll edges. The reports always
pair a `ScheduledIo` allocation write with io-driver readiness
bookkeeping, with no brr frames in either racing stack; the identical
tokio pattern without the in-process uring server runs clean.

Suppression matching is any-frame: an entry fires when *either* racing
stack has a frame containing the pattern, even if brr frames appear
elsewhere in the report. When triaging, re-run with
`TSAN_OPTIONS=suppressions=/dev/null` to see suppressed reports, and treat
any report with brr frames in a racing stack as real until shown
otherwise. New suppressions must be equally narrow and state their
evidence in the file (same standard as the leak policy in
[asan.md](asan.md)).

`race:ossl_ht_get` covers OpenSSL 3.6.0 hash-table key publication during
concurrent TLS context creation, found in [PR #1011's TSan job][openssl-ci].
The report paired `memcmp` in `ossl_ht_get` with `memcpy` in
`ossl_ht_insert`, reached from two independent `build_shared_s3_client`
tests. In [OpenSSL's hash table][openssl-ht], `alloc_new_value` copies the
key before `ossl_ht_insert_locked` publishes its pointer through
`ossl_rcu_assign_ptr`; the getter uses `ossl_rcu_deref` before comparing
the key. Those operations are [release stores and acquire loads][openssl-rcu].
The exact CI library contains the corresponding AArch64 `stlr`/`ldar`
instructions, but no TSan instrumentation for them. TSan sees the
intercepted copy and comparison without seeing the synchronization.

A standalone C control, with no brr or Rust code, reproduced the same
library build ID and offsets: initialize OpenSSL, then release eight
pthread workers from a barrier, each creating and freeing ten contexts
with `SSL_CTX_new(TLS_method())` and `SSL_CTX_free`. With suppressions
disabled, 15 of 20 fresh processes reported the race against Nix's OpenSSL
3.6.0. Rebuilding OpenSSL 3.6.0 with Clang and `-fsanitize=thread` made all
20 runs pass with no reports. The suppression targets only `ossl_ht_get`;
it must be reassessed if the conflicting accesses or OpenSSL's
synchronization change. Use an instrumented OpenSSL build and disable
suppressions when investigating a new report in this function.

Two entries cover [crossbeam-epoch][epoch-internal] freeing its own collector
bookkeeping: `<Node<SealedBag> as Pointable>::drop` (garbage-queue nodes)
and `<Local as Pointable>::drop` (records of exited participant threads).
brr reaches the collector through `metrics-util`'s `AtomicBucket`, the
histogram storage behind both brr's recorder and the `DebuggingRecorder`
used by metrics tests. The default collector is process-global, so any two
tests that record histograms concurrently share it. That is why the report
appeared in unrelated `slot_validation_e2e` metrics tests on several PRs
([example][epoch-ci]).

In the first shape, `Global::collect` frees a garbage-queue node that
another thread read earlier in `Queue::pop_if`. In the second, it frees an
exited thread's `Local` that another thread read while walking the
participant list in `try_advance`. All frames in both racing stacks belong
to crossbeam-epoch. The epoch protocol orders each free after the read:
`try_advance` observes each participant's `Release` unpin through a
`Relaxed` load followed by `fence(Acquire)`, and `pin`/`push_bag` issue
`fence(SeqCst)`. TSan does not model standalone fences, so it does not see
that edge.

A standalone control with no brr code, in which four threads repeatedly push
into and drain `AtomicBucket<f64>`, reported these races in 40 of 40 runs
with suppressions disabled and in none with the two entries.

The entries are deliberately anchored on these internal frees and not on
`Global::collect`. Deferred destructors of user values also run inside
`Global::collect`, and brr has some: moka, which backs the block cache in
`brr-sstdb/src/sst_cache.rs`, retires cached blocks through crossbeam-epoch,
and their buffers can be brr's unsafe `AlignedBuf`. Those destructors run as
siblings of the anchored frames rather than beneath them, so races in them
are still reported. In a negative control, a race planted in a deferred
destructor was reported in 5 of 5 runs with these entries; a
`Global::collect` pattern hid it in all 5. Reassess the entries if a report
ever places brr frames beneath either anchored frame.

[openssl-ci]: https://github.com/Nextdoor/brr/actions/runs/35277315032/job/105390955553
[openssl-ht]: https://github.com/openssl/openssl/blob/openssl-3.6.0/crypto/hashtable/hashtable.c#L530-L699
[openssl-rcu]: https://github.com/openssl/openssl/blob/openssl-3.6.0/crypto/threads_pthread.c#L563-L571
[epoch-internal]: https://github.com/crossbeam-rs/crossbeam/blob/crossbeam-epoch-0.9.18/crossbeam-epoch/src/internal.rs#L198-L262
[epoch-ci]: https://github.com/Nextdoor/brr/actions/runs/47458949769/job/145479444478

## Running TSan locally

`cargo tsan` is wired into the Nix dev shell (see `flake.nix`), so inside
`nix develop` / `direnv`:

```bash
cargo tsan test -p brr-storage --lib --tests --target aarch64-unknown-linux-gnu
```

The explicit `--target` is required (the wrapper rejects build/test
invocations without it): compiling for an explicit target — even the host
triple — is what keeps build scripts and proc macros unsanitized.

Expect the first run to be slow: `-Zbuild-std` compiles std and the whole
dependency graph sanitized, sharing nothing with your native
`target/debug`. The affinity regression test selects a CPU from the process's
allowed set, including on containerized hosts that exclude CPU 0.

A TSan report makes the test binary exit non-zero even when every test
assertion passed — look for `WARNING: ThreadSanitizer` blocks in the output,
not just the test summary line.
