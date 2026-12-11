---
name: profile
description: Profile brr under load to find CPU hotspots and measure throughput/latency. Use when optimizing performance, hunting bottlenecks, or validating that a change improved throughput.
context: fork
allowed-tools:
  - Bash
  - Read
  - Glob
  - Grep
  - Agent
  - Write
  - Edit
---

# Profile brr

Two scripts do the work. **Do not** re-derive the build/startup/perf commands by
hand — that variance is exactly what these scripts replace. Set a few
`BRR_PROFILE_*` environment variables and invoke the script.

- **`scripts/profile-brr.sh`** — one measured run: build, generate data, start
  brr, drive memtier under `perf`, summarize. Use for a single hotspot hunt.
- **`scripts/profile-ab.sh`** — build two git refs in isolated worktrees, run
  the identical load against the identical dataset, and emit a **differential
  flamegraph** plus a throughput/latency/hotspot-shift summary.

Both auto-enter the nix dev shell (`nix develop`) if `perf`/`cargo`/`inferno`
are not already on `PATH`, so they work whether or not you are inside it.

Results land in `$HOME/brr-profile/`. Heavy build artifacts and SST test data
go under `BRR_PROFILE_SCRATCH_DIR` (default `/scratch`), which should be a fast
local NVMe mount. Point it elsewhere if your machine has no `/scratch`.

## Single run

```bash
BRR_PROFILE_KEYS=100000 \
BRR_PROFILE_CONNECTIONS=128 \
BRR_PROFILE_PIPELINE=10 \
BRR_PROFILE_TEST_TIME=20 \
  ./scripts/profile-brr.sh
```

By default this profiles the buffered mmap fast path with checksum verification
skipped (`BRR_DIRECT_IO=0 BRR_ENABLE_MMAP=1 BRR_BLOCK_CACHE=0
BRR_SKIP_CHECKSUMS=1`). Override any toggle to measure a different read path.

The script prints the hunt summary (ops/sec, p99, top CPU functions) and writes
everything under `$HOME/brr-profile/run-<timestamp>/`. Report ops/sec, p99, and
the top 5–10 hotspot functions to the user.

## A/B two refs → flamegraph diff

```bash
BRR_PROFILE_BASE=origin/main \
BRR_PROFILE_HEAD=my-feature-branch \
BRR_PROFILE_KEYS=100000 \
BRR_PROFILE_CONNECTIONS=128 \
  ./scripts/profile-ab.sh
```

Produces, under `$HOME/brr-profile/ab-<timestamp>/`:

- `diff.svg` — differential flamegraph; **red = hotter in HEAD** (regressions),
  blue = hotter in base.
- `<base>.svg`, `<head>.svg` — per-ref flamegraphs.
- `summary.txt` — ops/sec, avg/p99/p99.9 latency deltas, and a hotspot-shift
  table (which functions gained/lost CPU sample share). Also printed to stdout.

The two refs run sequentially on the same pinned cores against one shared
dataset, so the only variable is the code. Worktrees check out **committed**
refs — commit your change before comparing.

## Configuration (`BRR_PROFILE_*` env vars)

Shared by both scripts:

| Var | Default | Meaning |
|-----|---------|---------|
| `BRR_PROFILE_KEYS` | `100000` | Keys generated/served. ~100 MB (fits cache). Bump for disk-bound runs. |
| `BRR_PROFILE_CONNECTIONS` | `128` | memtier connections. |
| `BRR_PROFILE_PIPELINE` | `10` | memtier pipeline depth. |
| `BRR_PROFILE_TEST_TIME` | `20` | Measured seconds. 20 for iteration, 60 for stable numbers. |
| `BRR_PROFILE_WARMUP` | `0` | Warmup seconds before measuring. Warm the cache for in-memory comparisons. |
| `BRR_PROFILE_PORT` | `6389` | brr server port. |
| `BRR_PROFILE_BRR_CORES` | auto | taskset cpuset for brr. Auto: 5 cores for brr / 1 for memtier when `nproc >= 6`, allocated from the process's allowed CPU set minus `BRR_PROFILE_EXCLUDE_CORES` (so it also works under a cgroup cpuset whose CPU ids don't start at 0). |
| `BRR_PROFILE_EXCLUDE_CORES` | `0` | CPUs kept out of the auto split, as a cpu list (`0`, `0,2-3`). Meant for containerized development, where core 0 often carries the host's IRQ and system load. Set to empty to use every allowed CPU. Ignored, with a warning, if it would leave fewer than 2 CPUs. |
| `BRR_PROFILE_MEMTIER_CORES` | auto | taskset cpuset for memtier. |
| `BRR_PROFILE_SCRATCH_DIR` | `/scratch` | Fast local scratch root (ideally NVMe). Data, target, and A/B worktree dirs default under it. |
| `BRR_PROFILE_DATA_DIR` | `$SCRATCH/brr-bench` (`$SCRATCH/brr-ab-data` for A/B) | SST test data. Reused if present. |
| `BRR_PROFILE_OUTPUT_DIR` | `$HOME/brr-profile/…` | Where results/SVGs land. |

`profile-brr.sh` only: `BRR_PROFILE_SCENARIO` (label), `BRR_PROFILE_FOLD=1`
(emit collapsed folded stacks), `BRR_PROFILE_REGEN=1` (regenerate data),
`BRR_PROFILE_SKIP_BUILD=1`, `BRR_PROFILE_BRR_BIN=<path>` (use a prebuilt binary),
`BRR_PROFILE_KEEP_BRR=1`, `BRR_PROFILE_KERNEL_STACKS=0` (see below).

## Kernel stacks

By default the profile captures **both user and kernel stacks**, so time spent
in syscalls, io_uring, and page-cache paths shows up in the flamegraph. This
needs `perf_event_paranoid<=1` and `kptr_restrict=0`; the script lowers both via
`sudo` at the start of a run and restores the originals on exit. Passwordless
`sudo` is required — without it the run warns and falls back to user-space-only
stacks. Set `BRR_PROFILE_KERNEL_STACKS=0` to skip the sysctl changes and profile
user space only.

`profile-ab.sh` only: `BRR_PROFILE_BASE`, `BRR_PROFILE_HEAD`,
`BRR_PROFILE_WORKTREE_DIR` (`$SCRATCH/brr-ab`), `BRR_PROFILE_KEEP_WORKTREES=1`.

## brr read-path toggles (exported to the server)

`serve-in-place` has no TOML config; the read path is chosen by env vars, which
both scripts set (to the defaults below) and export to the brr process. The
default profiles the buffered mmap fast path with checksums skipped. Override a
toggle to measure a different path; the summary/log records the values used.

| Env var | Default | Effect |
|---------|---------|--------|
| `BRR_DIRECT_IO` | `0` | `1` = io_uring + `O_DIRECT`, no page cache (forces mmap off). |
| `BRR_ENABLE_MMAP` | `1` | `1` = mmap fast path for page-cache-resident blocks, io_uring fallback for misses; `0` = pure io_uring through the page cache. |
| `BRR_BLOCK_CACHE` | `0` | `1` (+ `BRR_BLOCK_CACHE_SIZE=<bytes>`) = in-process Moka block cache; hits short-circuit the read path. Keep `0` when comparing mmap vs io_uring. |
| `BRR_SKIP_CHECKSUMS` | `1` | `1` = skip SST checksum verification; set `0` to measure checksum cost. |

## Common scenarios

- **Direct IO vs buffered**: run `profile-brr.sh` twice — once with
  `BRR_DIRECT_IO=1` and once with the default — and compare the two
  `run-*/results/*-hunt-summary.txt`.
- **mmap vs io_uring (in-memory)**: dataset must fit RAM (`BRR_PROFILE_KEYS=3000000`
  ≈ 3 GB). Set `BRR_PROFILE_WARMUP` high enough to warm the page cache, then
  compare the default (mmap) against `BRR_ENABLE_MMAP=0` (pure io_uring); keep
  `BRR_DIRECT_IO=0` and `BRR_BLOCK_CACHE=0` in both. In the io_uring run look for
  `io_uring_enter`/SQE/CQE and syscall overhead; under mmap those shrink and
  memcpy/`mincore` appear.
- **Checksum cost**: compare the default (skipped) against `BRR_SKIP_CHECKSUMS=0`
  to see how much CPU SST checksum verification adds (look for `xxh3` frames).
- **Dataset size**: vary `BRR_PROFILE_KEYS` — 100K (~100 MB, cached), 10M
  (~10 GB, partial), 100M (~100 GB, disk-bound).
- **Concurrency / pipeline sweeps**: for multi-point sweeps use
  `scripts/memtier-sweep.sh` directly (see its `--help`); the profile scripts
  drive a single point.

## Reading results

`profile-brr.sh` output dir (`$HOME/brr-profile/run-*/results/`):

- `*-hunt-summary.txt` — ops/sec, latency percentiles, top CPU functions, perf stat.
- `*-perf.data` — raw perf recording. `perf report -i <file>` for interactive drill-down.
- `*-perf-script.txt` — stack traces; `<scenario>.folded` is the collapsed form.
- `*-perf-stat.txt` — hardware counters (IPC, cache/branch misses).

Confirm disk-bound scenarios actually hit storage via the `process read MB` line
in the summary (from `/proc/<pid>/io`).
