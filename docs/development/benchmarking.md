# Benchmarking

The primary macrobenchmark path is now:

1. Start a real `brr` process against prepared benchmark data
2. Drive load from a separate `memtier_benchmark` process
3. Optionally capture profiling data for one selected point

This keeps the benchmark client-visible, reproducible, and simple to reason about.

The benchmark chart remains the canonical BRR-vs-Valkey comparison environment.
Use the chart when you want both systems deployed side-by-side in Kubernetes.
It can also deploy Kvrocks (`kvrocks.enabled`), measured in memory only.
Use the local scripts and CI workflow when you want fast BRR-only iteration,
regression checks, and bottleneck hunting.

For the opt-in reactor fairness controls and comparison matrix, see
[the connection scheduling experiment](chunk-yield.md).

## Latest Results (November 2026)

BRR, Valkey and Kvrocks were deployed with the
[benchmark chart](https://github.com/Nextdoor/brr/tree/main/charts/benchmark)
on dedicated i8g.2xlarge nodes, using the settings listed under
[Benchmark Setup](#benchmark-setup) below, and driven with an identical read-only
`memtier_benchmark` workload. The Kvrocks run was added in December 2026; the
brr and Valkey rows are the November runs and were not repeated alongside it.

| Server | Throughput | p50 | p90 | p99 | p99.9 | p99.99 | max |
|--------|-----------:|----:|----:|----:|------:|-------:|----:|
| Valkey 9.2 (in-memory) | 923K ops/s | 0.34 ms | 0.44 ms | 0.57 ms | 0.69 ms | 0.84 ms | 3.18 ms |
| brr, buffered I/O (page cache) | 888K ops/s | 0.35 ms | 0.47 ms | 0.61 ms | 0.75 ms | 0.97 ms | 4.58 ms |
| Kvrocks 2.17 (block cache) | 551K ops/s | 0.57 ms | 0.75 ms | 0.94 ms | 1.15 ms | 3.10 ms | 7.52 ms |
| brr, `O_DIRECT` (every GET reads NVMe) | 311K ops/s | 1.05 ms | 1.25 ms | 1.46 ms | 1.71 ms | 3.12 ms | 5.73 ms |

![GET latency by percentile for Valkey, brr with page cache, Kvrocks, and brr with O_DIRECT](/benchmarks/2026-12/get-latency-percentiles.svg)

- **Fixed load, not peak:** memtier keeps 320 requests in flight
  (32 connections × pipeline 10), so throughput here is roughly
  320 ÷ mean latency. Neither Valkey nor page-cache brr is saturated at this
  load; read their rows as a latency comparison at equal load, not as peak
  capacity.
- **Page cache:** the ~13 GB dataset fits in the kernel page cache, so brr
  serves every GET from memory. Its latency tracks Valkey's within 0.06 ms
  through p99.9.
- **Kvrocks:** measured in memory only, because it has no direct I/O mode. The
  dataset is fully compacted and held uncompressed in the RocksDB block cache,
  so this is a memory-to-memory comparison with page-cache brr: at the same
  320 requests in flight, brr serves 1.6× the throughput, with a p99.9 of
  0.75 ms against 1.15 ms and a p99.99 of 0.97 ms against 3.10 ms. Each row is
  a single 30-second run, so expect the p99.99 to vary more between runs than
  the lower percentiles. We did not measure Kvrocks' peak throughput.
- **`O_DIRECT`:** every GET bypasses the page cache and reads from NVMe (brr
  has no userspace block cache). At 311K ops/s brr saturates the node's NVMe
  throughput: AWS rates the i8g.2xlarge local SSD at roughly 300K random-read
  IOPS, and with block-aligned SSTs each GET costs about one device read. The
  drive is the bottleneck, not brr's CPU or network path. Latency rises to
  ~1 ms at p50 because each request waits on a device read under a deep
  queue.

### Benchmark Setup

- **Servers:** brr, Valkey and Kvrocks each on a dedicated **i8g.2xlarge** (8 vCPU
  Graviton4, 64 GiB RAM, local NVMe), pinned to 6 vCPU / 48 GiB with
  Guaranteed QoS.
- **brr:** checksums skipped, CPU pinning on. The two
  brr runs differ only in `storage.directIo` (`false` for page cache, `true`
  for `O_DIRECT`).
- **Valkey:** 9.2.0, `--io-threads 5`, `--maxmemory 40gb`, persistence off.
- **Kvrocks:** 2.17.0, `workers 6`, `rocksdb.block_cache_size 32768` (32 GiB),
  otherwise the chart's `kvrocks.config` defaults (4 KiB blocks, no
  compression). The setup Job compacts it and warms the block cache until a
  pass has no misses.
- **Dataset:** 12.5M keys, 1 KiB `ycsb-compressible` values; brr reads block-aligned
  SSTs (`setupJob.blockAlign: true`).
- **Client:** `memtier_benchmark` on a separate c8g pod in the same AZ.
- **Workload:** 100% GET, uniform random keys across the full keyspace,
  8 threads × 4 connections (32 connections), pipeline 10, 30 seconds.

```bash
memtier_benchmark -s $HOST -p $PORT \
  --key-prefix="bench:" --key-minimum=1 --key-maximum=12500000 \
  --key-pattern=R:R --ratio=0:1 \
  -t 8 -c 4 --pipeline=10 \
  --distinct-client-seed \
  --randomize \
  --test-time 30 --hide-histogram \
  --hdr-file-prefix=<brr|valkey|kvrocks|brr-directio>
```

Raw HDR percentile distributions:
[Valkey](/benchmarks/2026-11/valkey-latency-percentiles.txt),
[brr (page cache)](/benchmarks/2026-11/brr-latency-percentiles.txt),
[Kvrocks](/benchmarks/2026-11/kvrocks-latency-percentiles.txt),
[brr (`O_DIRECT`)](/benchmarks/2026-11/brr-directio-latency-percentiles.txt).

## Setup

```bash
# If you are not already in a Nix shell:
nix develop

BENCH_DIR=/tmp/brr-bench
mkdir -p "$BENCH_DIR/results"
```

Set `BENCH_DIR` to a fast local disk with enough space for generated SSTs and
profiling output.

## Fast Bottleneck Hunt

Use this for day-to-day optimization work when one profiled benchmark point is
enough.

The benchmark scripts are client-only: start `brr` first and keep `BRR_PID` for
profiling and disk-read accounting.

```bash
cargo build --release -p brr-server -p brr-testgen \
  --bin brr --bin brr-testgen

KEYS=100000
./target/release/brr-testgen \
  -o "$BENCH_DIR" -n bench -k "$KEYS" -s 1 \
  --seed 42 --value-format ycsb --table-layout unpartitioned --skip-expected-data

BRR_DIRECT_IO=1 ./target/release/brr serve-in-place "$BENCH_DIR/manifests" \
  --bind 127.0.0.1:6389 >"$BENCH_DIR/brr.log" 2>&1 &
BRR_PID=$!
./scripts/wait-for-brr.sh --url http://127.0.0.1:8080/startup --timeout 60

./scripts/bottleneck-hunt.sh \
  --host 127.0.0.1 \
  --port 6389 \
  --status-base-url http://127.0.0.1:8080 \
  --key-maximum "$KEYS" \
  --connections 128 \
  --pipeline 10 \
  --test-time 20 \
  --brr-pid "$BRR_PID" \
  --profile perf \
  --output-dir "$BENCH_DIR/results"

cat "$BENCH_DIR"/results/*-hunt-summary.txt
kill "$BRR_PID"
```

The summary file includes throughput, latency, disk-read accounting, and the
top CPU functions. The output directory also contains the raw benchmark JSON and
`perf` artifacts.

## Disk Scenario Quick Start

The disk scenario assumes:

- `BRR_DIRECT_IO=1`
- benchmark SSTs written with unpartitioned index/filter blocks
- uniform random `GET` load generated by `memtier_benchmark`

Example: target roughly 1 GiB of in-memory index/filter metadata and a 20:1
data-to-index ratio with compressible 200B values.

Run the [setup](#setup) commands first.

```bash
# 1. Build the binaries used by the benchmark path
cargo build --release -p brr-server -p brr-testgen

# 2. Generate benchmark data
DATA_RATIO=20
APPROX_VALUE_BYTES=200
TARGET_INDEX_RESIDENT_BYTES=$((1024 * 1024 * 1024))
KEYS=$((TARGET_INDEX_RESIDENT_BYTES * DATA_RATIO / APPROX_VALUE_BYTES))

./target/release/brr-testgen \
  -o "$BENCH_DIR" \
  -n bench \
  -k "$KEYS" \
  -s 1 \
  --seed 42 \
  --value-format ycsb-compressible \
  --value-size 200 \
  --table-layout unpartitioned \
  --skip-expected-data

# 3. Start brr in in-place mode (no config file needed)
BRR_DIRECT_IO=1 ./target/release/brr serve-in-place "$BENCH_DIR/manifests" \
  --bind 127.0.0.1:6389 &
BRR_PID=$!

# 4. Wait for startup readiness
./scripts/wait-for-brr.sh --url http://127.0.0.1:8080/startup --timeout 30

# 5. Run a connection sweep (pipeline fixed at 1)
./scripts/memtier-sweep.sh \
  --mode connection \
  --scenario disk-connection-sweep \
  --host 127.0.0.1 \
  --port 6389 \
  --key-maximum "$KEYS" \
  --pipeline 1 \
  --test-time 30 \
  --warmup-time 10 \
  --output-dir "$BENCH_DIR/results"

# 6. Run a pipeline sweep (connections fixed at 128)
./scripts/memtier-sweep.sh \
  --mode pipeline \
  --scenario disk-pipeline-sweep \
  --host 127.0.0.1 \
  --port 6389 \
  --key-maximum "$KEYS" \
  --connection 128 \
  --pipelines 1,2,4,8,10,16,32,64 \
  --test-time 30 \
  --warmup-time 10 \
  --output-dir "$BENCH_DIR/results"
```

Each sweep point writes a summary JSON file such as:

- `benchmark-disk-connection-sweep-c128-p1.json`
- `benchmark-disk-pipeline-sweep-c128-p10.json`

The script also writes raw memtier JSON and logs alongside those summaries.
When `--brr-pid` is provided, the summary also includes `/proc/<pid>/io`
`read_bytes` and can assert that physical read bytes remain proportional to the
measured op count for disk-oriented scenarios.

## Profiling A Selected Point

To capture a representative profile through the same harness, attach `perf` to a
known `brr` pid and select the sweep point to profile:

```bash
./scripts/memtier-sweep.sh \
  --mode connection \
  --scenario disk-profile \
  --host 127.0.0.1 \
  --port 6389 \
  --key-maximum "$KEYS" \
  --connections 128 \
  --pipeline 10 \
  --test-time 30 \
  --warmup-time 10 \
  --output-dir "$BENCH_DIR/results" \
  --brr-pid "$BRR_PID" \
  --perf both \
  --profile-connections 128 \
  --profile-pipeline 10
```

This writes the normal sweep summary plus `perf` output for the selected point.

## Key Format

Keys are stored in a format compatible with `memtier_benchmark`:

- SST files contain raw numeric keys: `0`, `1`, `2`, ...
- BRR keys have keyspace prefix: `bench:0`, `bench:1`, ...

This allows using memtier's `--key-prefix` option to match the exact key format.

## Notes

- For low-concurrency measurements, keep the load generator thread count low so
  the client does not dominate the result.
- brr has no userspace block cache. Page-cache-resident blocks are served
  through the mmap fast path (on by default) and the rest go through io_uring;
  with `enable_mmap = false` (or `BRR_ENABLE_MMAP=0`), all reads go through
  io_uring to disk (or the kernel page cache when `O_DIRECT` is off).
  Benchmarks should record the mmap and `O_DIRECT` settings and whether the
  page cache was warm — a warm page cache turns a disk benchmark into a
  memory benchmark without changing any reported flag.

## Performance Targets

| Scenario | Target |
|----------|--------|
| Cached reads (page cache hit) | p999 < 1ms (single-digit μs typical) |
| Disk reads (page cache miss) | p99 < 1ms (~50-100μs NVMe) |

## Related

- [Testing](testing.md) — Integration test suite
- [Memory Management](../operations/memory.md) — Cache sizing affects benchmark results
- [Metrics](../operations/metrics.md) — Monitor `brr_command_duration_seconds` during benchmarks
