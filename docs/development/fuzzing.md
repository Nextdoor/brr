# Fuzzing: Assessment & Improvement Plan

This document assesses the current fuzz-testing setup in brr, explains why it
catches less than it appears to, and proposes a prioritized set of changes.

## Current state

Five crates carry `cargo-fuzz` harnesses, nineteen targets total:

| Crate | Target | Exercises |
|-------|--------|-----------|
| `brr-protocol` | `resp_parse` | `Parser::parse` on arbitrary bytes; bounds checks on `consumed` |
| `brr-protocol` | `resp_command` | `parse_command` (zero-copy command parser); frame-delimit consistency |
| `brr-protocol` | `resp_pipeline` | `parse_commands` over a `BytesMut`; buffer-accounting invariants |
| `brr-protocol` | `resp_roundtrip` | parse → `serialize_flat` → re-parse → equality (RESP2 differential oracle) |
| `brr-protocol` | `resp3_roundtrip` | parse → RESP3 `serialize` → re-parse; fixed-point oracle (null collapse) |
| `brr-protocol` | `parse_commands_limited` | bounded pipeline parse; differential vs `parse_commands` |
| `brr-protocol` | `serializer_injection` | `arbitrary`-derived `RespValue` → RESP2/RESP3 serialize → re-parse; asserts a single frame consuming the whole buffer (frame-injection oracle) |
| `brr-protocol` | `hash_slot` | cluster hash-slot computation; differential vs a spec-literal CRC16/hashtag oracle + hashtag co-location |
| `brr-sstfile` | `block_data` | data-block parse + user-key lookup + range/full scan; size-limit boundaries and result-preservation checks |
| `brr-sstfile` | `block_index` | delta/full-handle index parsing with/without first-key payloads; seek and handle-enumeration agreement |
| `brr-sstfile` | `decompress` | Snappy/Zstd/LZ4/LZ4HC decompression of malformed input (no dictionary) |
| `brr-sstfile` | `decompress_dict` | LZ4+dict / Zstd+dict decompression; reused-context dict set→clear→set transitions |
| `brr-sstfile` | `sst_open` | whole-file open: footer, metaindex, properties, bloom, index |
| `brr-sstfile` | `bloom` | standalone bloom filter-block parse (strict + RocksDB-compatible) + membership probe |
| `brr-server` | `connection` | full `handle_connection_uring` over a compio loopback socket |
| `brr-server` | `connection_data` | same handler against a populated coordinator: GET/MGET/EXISTS/SCAN execute for real (glob matching, cursor composition) |
| `brr-sstdb` | `scan_cursor` | positioned SCAN over real snapshot stores; cursor livelock (mid-scan cursor colliding with `START`), key-set completeness, legacy delta-bit restart contract, tombstone rejection at open, hostile cursors |
| `brr-sstdb` | `get_path` | Real SST point lookups against an exact value oracle, multi-get/exists agreement, and range-scan phantom checks |
| `brr-storage` | `manifest_parse` | keyspace-manifest JSON parse + validation (the S3 trust boundary): postconditions, slot-routing agreement, shard-ownership tiling, serialize/parse roundtrip |

CI (`.github/workflows/component-fuzz.yml`, called from `build-pr.yml` and
`build-main.yml`) builds all targets and runs them concurrently on one runner —
**30 s each on PRs, 120 s on main** — and a crash fails the build. A downstream
job `needs: [..., fuzz]`, so fuzz failures are a blocking gate.

`cargo-fuzz`'s default build provides AddressSanitizer plus overflow/debug
assertions, so memory-safety and arithmetic-overflow bugs are caught **when the
code is reached**.

### Harness layout and seed replay

In `brr-protocol`, `brr-sstfile`, and `brr-storage`, a target's body is not in
its `fuzz_targets/<target>.rs` binary. It lives in the fuzz crate's library, at
`crates/<crate>/fuzz/src/<target>.rs`, as a `pub fn run(data: &[u8])`. The
binary is a one-line `fuzz_target!` wrapper that calls it. Each of those crates
also has an integration test, `tests/fuzz_seed_replay.rs`, that includes the
same harness files with `#[path]` and runs every committed seed in
`fuzz/seeds/<target>/` through them, in name order.

Committed seeds are therefore exercised in three places:

- **Natively, on every PR**, as part of the ordinary `cargo test` run. A seed
  that panics fails unit tests directly, with no fuzz build needed, and the
  replay prints each seed path so the failing one is identifiable.
- **Under Miri** (`scripts/miri.sh`, the `*-fuzz-seeds` runs), which checks the
  parsers for undefined behaviour on the malformed inputs the fuzzers kept. See
  [Miri](./miri.md).
- **By `cargo fuzz`**, which merges the seed dirs into the corpus as before.

`brr-server` (`connection`, `connection_data`) and `brr-sstdb` (`scan_cursor`,
`get_path`) keep their bodies in `fuzz_targets/` and have no replay test: their
harnesses drive sockets, io_uring, or per-iteration SST files, which neither the
plain test run nor Miri can host cheaply.

Because a harness file is compiled into two crates (the fuzz crate and the
parent crate's test), it has to be self-contained:

- Use only crates that both sides depend on. Nothing from `libfuzzer_sys` goes
  in `src/`. A harness that needs `arbitrary` (`serializer_injection`) needs it
  as a dev-dependency of the parent crate, at the same version the fuzz crate's
  `Cargo.lock` pins, or a seed can decode to a different value in each runner.
- Don't reach sibling harness modules through `crate::` paths, which resolve
  differently in the two crates.
- Structured (`Arbitrary`) harnesses also expose a byte-level entry point, as
  `serializer_injection::run_bytes` does, because the replay feeds raw seed files.

**Adding a target** to one of these three crates:

1. Write the body as `pub fn run(data: &[u8])` in `fuzz/src/<target>.rs`, and
   add `pub mod <target>;` to `fuzz/src/lib.rs`.
2. Add the one-line wrapper in `fuzz_targets/<target>.rs` and its `[[bin]]`
   entry in `fuzz/Cargo.toml`.
3. Commit at least one seed to `fuzz/seeds/<target>/`. The replay asserts that
   the directory is non-empty.
4. In `tests/fuzz_seed_replay.rs`, add a `#[path]` module and a
   `#[test] fn <target>_seeds()` that calls `replay("<target>", <target>::run)`.
5. If the target runs under Miri, raise the crate's `*-fuzz-seeds` floor in
   `scripts/miri.sh` by one.

Nothing enforces step 4. A target that skips it still fuzzes, but its seeds are
never replayed by `cargo test` or under Miri.

### What's done well

- The right crates are targeted: the two genuinely untrusted binary parsers are
  RESP (client input) and the SST file format (data fetched from object store).
  Manifest data is JSON via `serde_json` (already memory-safe and upstream-fuzzed);
  there is no RDB-parsing surface. So crate selection is correct.
- Good oracles. `resp_roundtrip` is a differential parse/serialize check — the
  strongest target kind. The SST targets assert bounds and run the borrowed
  `*_in_block` primitives that the production read path actually uses.
- Structured `arbitrary` inputs (block bytes + lookup/seek/scan keys) instead of
  raw byte slices, so a single input drives multiple code paths.
- Targets are a blocking CI check, not advisory.

## The core problem: the fuzzers can't reach the code they target

> **Resolved by P0 (#855).** Seed corpora and dictionaries are now committed and
> the corpus is cached across CI runs, so the targets start warm. The diagnosis
> below is retained as the rationale for that work.

**Originally there was no seed corpus, and `corpus/` was `.gitignore`d in both
crates.** Every
CI run starts from an empty corpus, and nothing is persisted or cached between
runs. For structured/binary formats a coverage-guided fuzzer starting cold spends
nearly all of its time bouncing off entry validation and never synthesizes a
valid input.

Concrete proof for `sst_open`: `decode_footer` (`crates/brr-sstfile/src/coding.rs`)
requires an exact 8-byte `TABLE_MAGIC_NUMBER` at a fixed offset in a 53-byte
footer. A fuzzer starting from empty corpus must reproduce a specific 64-bit
constant by chance — effectively impossible in 30 s. The footer / metaindex /
properties / bloom / index parsing that `sst_open` advertises is therefore
**never exercised**. The same dynamic applies to `block_data` / `block_index`
(rarely build a parseable block) and weakens `resp_roundtrip` (rarely reaches
nested arrays or multi-bulk frames).

The harnesses are present and correct, but structurally unable to get past the
front door. This is the difference between "we have fuzz targets" and "our fuzz
targets can catch issues."

Compounding factors:

1. **Corpus is not persisted across runs** — no commit, no `actions/cache`, no
   artifact restore. Every run is a cold 30 s start; coverage never accumulates.
2. **Duration is too short for a cold start**, and seven targets share one
   CPU-contended runner.
3. **The dictionary is dead.** `brr-protocol/fuzz/resp.dict` exists, but the CI
   `cargo fuzz run` command never passes `-dict=`, and `cargo-fuzz` does not
   auto-load an arbitrarily-named dict. There is no dict for the SST targets.

## Coverage gaps (missing targets)

- ✅ **Connection / protocol state machine** — *closed by P1 #4.* The
  `brr-server` `connection` target drives the real `handle_connection_uring`
  over a compio loopback socket. This is the layer where partial-read /
  response-coalescing / buffer-accounting bugs live — directly relevant to the
  io_uring zero-copy send work (the `BRR_ZEROCOPY` / `BRR_ZEROCOPY_FLUSH_THRESHOLD`
  plumbing in `startup.rs` and `resp_protocol_server.rs`). The abandoned
  `origin/connection-fuzz-target` branch predated the monoio → compio migration,
  so it was ported, not rebased.
- ✅ **`parse_commands_limited`** — *closed by P1 #5.* The bounded pipeline
  variant now has a differential oracle against `parse_commands`, pinning its
  off-by-one-prone limit accounting.
- ✅ **RESP3 serialization** — *closed by P1 #5.* The `resp3_roundtrip` target
  exercises the RESP3 `serialize` path (`VectoredBuf`, `ProtocolVersion::Resp3`)
  that `resp_roundtrip` (RESP2 only) never reached. Today `RespValue`
  (`crates/brr-protocol/src/resp.rs`) implements three RESP3-specific
  variants — `Null` (`_\r\n`), `Map` (`%…`) and `Verbatim` (`=…`) — plus RESP3
  framing for null bulk/array (`$-1`/`*-1` → `_`). The target's oracle is
  structural, so the other RESP3 types (Double, BigNumber, Push, Set) are
  covered automatically as they land — just add seeds.
- ✅ **Serializer-injection** — *closed by the `serializer_injection` target.*
  The round-trip targets seed values by *parsing* bytes, so they can never
  construct a `SimpleString`/`Error` whose content embeds `\r\n` (the parser
  stops a line at the first `\r\n`). The new target builds an `arbitrary`-derived
  `RespValue` **directly** (the way a command handler does), serializes it under
  RESP2 and RESP3, and asserts the bytes re-parse to exactly one frame that
  consumes the whole buffer. It immediately surfaced a real bug: the serializer
  wrote `+`/`-` content unescaped, so a handler-built simple string/error with an
  embedded `\r\n` split the reply into extra frames (response splitting). Fixed
  by neutralizing the embedded `\r\n` *sequence* in these two line-delimited types
  on serialize (`neutralize_crlf` in `resp.rs`). Only the two-byte sequence is
  touched — a lone `\r` or `\n` is not a frame delimiter and is left intact, so
  serialization stays a faithful inverse of the parser, which keeps them, and the
  `resp_roundtrip` / `resp3_roundtrip` equality oracles keep holding.
  Length-prefixed bulk strings are unaffected.
- ✅ **Dictionary decompression** — *closed by the `decompress_dict` target.* The
  dictionary is read from the SST file itself (`reader.rs`) and blocks are then
  decompressed through it via `LZ4_decompress_safe_usingDict` and zstd's
  `DecoderDictionary` (the unsafe raw-pointer dance in
  `DecompressContext::set_dict_unchecked`). The target derives a `[dict][body]`
  pair from one input, runs both the owned and buffered decode paths, and reuses
  a single context across dict / no-dict calls so the set→clear→set dictionary
  transitions the safety invariant relies on are exercised.
- **Regression corpus** — *mechanism in place.* The seed replay (see
  [Harness layout and seed replay](#harness-layout-and-seed-replay)) runs every
  committed seed under `cargo test`, so a found-and-fixed crash is pinned
  against reintroduction once its minimized reproducer is committed to
  `fuzz/seeds/<target>/`. This covers the three crates with a replay test, not
  `brr-server` or `brr-sstdb`.

## Proposed changes (prioritized)

**Status:** P0 landed in #855; P1 (#4 connection target, #5 RESP3 round-trip +
`parse_commands_limited`) has landed. P2 #6 (nightly long-running fuzz) has
landed. P2 #7's dict-decompress target has landed (`decompress_dict`), and
committed seeds are now replayed as regression tests (see
[Harness layout and seed replay](#harness-layout-and-seed-replay)).

### P0 — make the existing fuzzers actually reach deep code — ✅ done (#855)

1. Add committed **seed corpora** for every target, generated from real artifacts:
   dump real SST files and isolated data/index blocks from a test DB into
   `brr-sstfile/fuzz/seeds/<target>/`, and capture real RESP frames (including
   pipelines and RESP3) into `brr-protocol/fuzz/seeds/<target>/`. `cargo-fuzz`
   merges seed dirs into the corpus on run.
2. **Persist the corpus across CI runs** with `actions/cache` keyed per target,
   seeded from the committed seeds. This is what turns each 30 s run from a cold
   start into accumulating coverage.
3. **Wire up the dictionaries**: pass `-dict=` in the CI command, and add an SST
   dict (magic bytes, format-version constants, compression-type bytes, varint
   patterns).

Without P0, every other target — including a new connection target — would be
equally coverage-starved. This is the highest-leverage work.

### P1 — close the highest-value gaps — ✅ done

4. ✅ Resurrected the **connection-level target**, ported to the compio runtime
   (`brr-server/fuzz`, target `connection`). Drives the real
   `handle_connection_uring` over a loopback socket. The fuzzer also derives the
   `ServerState` config from the input — write fragmentation, pipeline depth,
   output- and read-buffer limits, and the zero-copy threshold — with ranges
   straddling the production defaults, so boundary bugs are reachable at any
   depth/size/threshold rather than only at one hand-picked config.
5. ✅ Added a **RESP3 round-trip** target (`resp3_roundtrip`, covering the
   implemented `Null` and `Map` variants and extending automatically as more
   RESP3 types land) and a **`parse_commands_limited`** target.

### P2 — durability

6. ✅ **Nightly long-running fuzz** (`.github/workflows/fuzz-nightly.yml`,
   `scripts/fuzz-nightly.sh`). Coverage-guided fuzzing wants hours, not the
   30–120 s a gating CI job can spare, so the long runs moved to a scheduled
   *discovery* job (07:00 UTC daily, ~1 h/target, `workflow_dispatch` to
   override duration). Three decisions shaped it:

   - **Warm corpus lives in workflow artifacts, not on the runner.** Each
     target's minimized corpus is a `fuzz-corpus-<target>` artifact (90-day
     retention). Every nightly leg restores the newest one from the default
     branch (`scripts/fuzz-corpus-fetch.sh`), grows it, and uploads the result
     as the next. The per-PR / main runs restore the same artifact, so the
     nightly depth compounds across *all* fuzzing rather than being siloed on
     one box. The corpus is small (~20k files, ~13 MB across all targets), and
     keeping it in GitHub means a fork gets identical behaviour with no
     credentials or external storage: a fresh fork has no artifacts and starts
     from the committed seeds. The same script pulls the corpus locally:
     `scripts/fuzz-corpus-fetch.sh <target> crates/<crate>/fuzz/corpus/<target>`.
   - **Tolerant of spot reclaim.** Runners are spot, so a leg can be killed
     mid-flight. A reclaimed leg uploads nothing, so the next night resumes
     from the last good artifact; an interruption costs that target one night
     of growth. A restore *error* fails the leg instead of fuzzing from seeds,
     so a transient API failure can't replace the corpus with a seed-only one.
   - **Parallelism: matrix × per-core workers.** Each target is its own matrix
     job (independent code surfaces, no contention), and within a job libFuzzer
     runs one worker per core (`-jobs=$(nproc) -workers=$(nproc)`) — the cheap,
     big multiplier. This is deliberately *not* `-fork`: fork mode is
     upstream-experimental and crashes reproducibly under AddressSanitizer in
     its parent-side corpus merge (negative-size-param in `RunOneMergeJob`),
     independent of the code under test, so every target hit the identical
     crash. `-jobs/-workers` instead re-execs independent single-process
     fuzzers that share the corpus dir, so coverage still propagates between
     them. Spreading a *single* target across multiple machines gives only
     diminishing returns and needs a corpus merge step, so it's deliberately
     not in v1. Worker mode also keeps fuzzing past an individual
     crash/OOM/timeout, so a run collects every
     finding; the job fails (and opens/updates a `fuzz-crash` issue) only after
     the run, based on what landed in the artifacts dir. A dedicated
     `fuzz-arm64` runner class (≥64 GB) guarantees memory for all workers.
   - **Bounded corpus.** After each session the nightly runs `cargo fuzz cmin`
     before uploading, so the durable corpus stays coverage-equivalent instead
     of growing without bound — restore time on the short gating job scales
     with corpus size. The job also fails loudly if the fuzzer exits non-zero
     with no findings (a broken build must not pass as a green no-op).
     Reproducers are kept as `fuzz-crashes-<target>` artifacts for 90 days and
     linked from the `fuzz-crash` tracking issue.
   - **Explicit hang budget.** Every run (nightly and the short gate) passes
     `-timeout`: 10 s per input by default, 60 s for the targets whose
     iterations do real I/O — `connection` and `connection_data` (socket I/O,
     legitimately waiting out the harness's 2 s handler timeouts and 5 s join
     bounds) and `scan_cursor` / `get_path` (SST files written and opened per iteration).
     libFuzzer's default per-input timeout is 1200 s, which would let an
     accidentally-quadratic input stall a nightly worker for 20 minutes per
     unit — or wedge the gating job wholesale — instead of surfacing as a
     `timeout-*` reproducer through the same artifacts path as a crash. The
     budgets leave orders of magnitude of headroom over a legitimate unit
     (parser targets execute one in microseconds), so a trip is a real
     slow-input finding, not noise.

   The per-PR / main `component-fuzz.yml` restores the same artifacts at the
   start of every run but never writes them: the 30–120 s runs add little the
   nightly won't find, and PR-branch finds must not pollute the canonical
   corpus. Restore is best-effort: with no artifact or an API error the run
   still proceeds from committed seeds.

   After each nightly target finishes, a best-effort **coverage report**
   (`scripts/fuzz-coverage.sh`) replays the grown corpus + committed seeds
   through an instrumented build and emits a per-target llvm-cov summary
   (scoped to the crate under test) to the run's step summary. This is the
   measurement the warm-corpus work never had: it shows whether the corpus
   actually reaches the deep parsing code and where each target plateaus, so a
   target that silently stops reaching its code (e.g. after a refactor) is
   visible rather than a green no-op. The script uses `cargo fuzz coverage`
   only to *build* the instrumented binary and replays the corpus itself in a
   single `-runs=0` process with a `%p` profile pattern — cargo-fuzz's own
   replay writes every corpus dir's profile to one fixed filename, which
   silently dropped all but the last dir's coverage. It is a report, never a
   gate — `cargo fuzz`'s minimal nightly ships no llvm-tools, so the script
   merges the raw profile and reports with the dev-shell's
   `$LLVM_PROFDATA`/`$LLVM_COV`, and any tooling gap degrades to a warning.

   Each leg then uploads its profile + instrumented binary as a short-retention
   artifact, and a final **coverage-union job** (`scripts/fuzz-coverage-union.sh`)
   merges them into one llvm-cov table per crate in the run summary. Per-target
   TOTALs are diluted by every module the target never aims at; the union is
   the number that says what the night's fuzzing reached in total, and where a
   new target is needed.
7. ✅ Fuzzed the **dictionary-decompression path** (`decompress_dict`). The
   **regression corpus** now has a home: committed seeds are replayed by
   `cargo test` (and under Miri) in `brr-protocol`, `brr-sstfile`, and
   `brr-storage`, so pinning a fixed crash means committing its minimized
   reproducer to `fuzz/seeds/<target>/`.

## Suggested sequencing

P0 lands first (one PR, or one per crate). P1 #4 (connection target) follows since
it covers the code under active change. P1 #5 and P2 can land independently. Each
is a separate PR off `main`.

## SST block harness seeds

`block_data` continues to consume raw decompressed block bodies. It derives
user-key probes by removing the eight-byte sequence/type trailer from decoded
internal keys, while retaining internal keys for raw lookups. It exercises zero,
below, equal, and above entry-size limits; a successful bounded GET or SCAN must
return the same result as the corresponding unlimited operation. Arbitrary
malformed blocks need not have sorted keys or a coherent hash index, so GET and
SCAN are not assumed equivalent on those inputs.

`block_index` uses bit 0 of its existing selector byte for delta encoding and
bit 1 for first-key payloads. Existing `0x00` and `0x01` seeds retain their
meaning. The two handle-enumeration APIs must agree on validity and handles.

The seed generator validates exact lookup/scan results and size-limit boundaries
for hash-indexed blocks with restart intervals 1 and 4. It also validates seeks
and enumeration for both first-key index encodings, including shared prefixes,
alignment gaps, signed deltas, and multibyte first-key lengths. Generate to a
scratch directory to copy only new seeds without rewriting existing SST files:

```bash
direnv exec . cargo run -p brr-sstfile --example gen_fuzz_seeds -- /tmp/sst-seeds
```
