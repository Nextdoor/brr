```
██████╗ ██████╗ ██████╗
██╔══██╗██╔══██╗██╔══██╗
██████╔╝██████╔╝██████╔╝
██╔══██╗██╔══██╗██╔══██╗
██████╔╝██║  ██║██║  ██║
╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝
BRR
Make slowly changing data go brr
```

BRR is a read-only distributed key-value store that serves large, batch-computed datasets with Valkey-like performance at a fraction of the cost.

### Key Characteristics

- **Read-only API**: GET, MGET, EXISTS + Valkey cluster routing
- **Batch updates only**: Data ingested via SST files from offline processes
- **High performance, high throughput**: Valkey-level latency when data is in memory (p99.9 0.75 ms vs 0.69 ms at equal load); 310K+ QPS straight from NVMe, limited by the drive
- **Cost efficient**: Serve datasets 100x larger than RAM from NVMe at a fraction of ElastiCache pricing
- **Zero-downtime updates**: Atomic snapshot cutover
- **Valkey-compatible**: Works with existing Valkey cluster clients

### Benchmark Highlights

brr, Valkey 9.2 and Kvrocks 2.17 benchmarked with each server on a dedicated **i8g.2xlarge** ($0.69/hr on-demand; 8 vCPU Graviton4, 64 GiB RAM, local NVMe), with the same read-only `memtier_benchmark` workload (12.5M keys, 1 KiB values, uniform random GETs).

*Fixed load: 32 connections × pipeline 10 (320 requests in flight). This compares latency at equal load; it does not measure peak throughput.*

| Server | Throughput | p50 | p99 | p99.9 | p99.99 |
|--------|-----------:|----:|----:|------:|-------:|
| Valkey 9.2 (in-memory) | 923K ops/s | 0.34 ms | 0.57 ms | 0.69 ms | 0.84 ms |
| brr, buffered I/O (page cache) | 888K ops/s | 0.35 ms | 0.61 ms | 0.75 ms | 0.97 ms |
| Kvrocks 2.17 (block cache) | 551K ops/s | 0.57 ms | 0.94 ms | 1.15 ms | 3.10 ms |
| brr, `O_DIRECT` (every GET reads NVMe) | 311K ops/s | 1.05 ms | 1.46 ms | 1.71 ms | 3.12 ms |

![GET latency by percentile for Valkey, brr with page cache, Kvrocks, and brr with O_DIRECT](docs/public/benchmarks/2026-12/get-latency-percentiles.svg)

When the data fits in memory, brr's latency tracks Valkey's within 0.06 ms through p99.9. Kvrocks, an on-disk (RocksDB) server that also had the whole dataset in memory, had a p99.9 of 1.15 ms against brr's 0.75 ms, and a p99.99 of 3.10 ms against 0.97 ms. With `O_DIRECT`, every GET is a random read from NVMe, and brr saturates the node's NVMe throughput: the drive, not brr, sets the ceiling.

<details>
<summary>Methodology</summary>

- **Servers**: brr, Valkey and Kvrocks on separate i8g.2xlarge nodes, each pinned to 6 vCPU / 48 GiB (Guaranteed QoS)
- **brr**: the two runs differ only in `storage.directIo`
- **Valkey**: 9.2.0, `--io-threads 5`, persistence off
- **Kvrocks**: 2.17.0, 6 workers, 32 GiB block cache, no compression; fully compacted and warmed before the run. Measured in December 2026, the others in November
- **Dataset**: 12.5M keys, 1 KiB `ycsb-compressible` values; brr reads block-aligned SSTs
- **Client**: `memtier_benchmark` on a separate c8g pod in the same AZ; 8 threads × 4 connections, pipeline 10, 30 s, `--key-pattern=R:R --ratio=0:1`

Deployed with the [benchmark chart](charts/benchmark/). See [Benchmarking](docs/development/benchmarking.md) for the full percentile breakdown, exact commands, and raw HDR data.

</details>

### Cost Comparison

| Solution | Monthly Cost | Notes |
|----------|-------------|-------|
| ElastiCache r6gd.xlarge | ~$570 | Managed Valkey with SSD tiering (4 vCPU, 26 GiB) |
| BRR on i8g.2xlarge (on-demand) | ~$501 | 310K QPS with every read from NVMe; data need not fit in RAM (8 vCPU, 64 GiB, NVMe) |
| BRR on i8g.2xlarge (1yr RI) | ~$320 | Same performance, reserved pricing |
| BRR on i8g.2xlarge (3yr RI) | ~$200 | Best price-performance |

BRR's key cost advantage: it doesn't require data to fit in RAM. With every read forced to NVMe (`O_DIRECT`), a single i8g.2xlarge still serves 310K QPS at ~1.5 ms p99, so the dataset can grow well past RAM, while ElastiCache would need multiple nodes or a much larger instance to hold the same data in memory.

## Quick Start

```bash
docker pull ghcr.io/nextdoor/brr:latest
docker run -p 6379:6379 -v /path/to/data:/data ghcr.io/nextdoor/brr:latest
```

See [Getting Started](docs/getting-started/quickstart.md) for full setup instructions.

## How brr Is Built

brr is developed with heavy assistance from AI coding agents, which do much of the work across writing code, testing, benchmarking, and debugging. Humans lead the ideas and design, direct and review that work, and decide what ships. We say this openly because it shaped how the project was built. If you are not comfortable running AI-developed code, brr is not for you.

## Development

For local setup, `cargo build`, tests, and the PR workflow, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Documentation

| Section | Description |
|---------|-------------|
| [Overview](docs/overview.md) | Problem statement, constraints, and tradeoffs |
| [Getting Started](docs/getting-started/) | Quickstart, configuration, Kubernetes deployment |
| [Concepts](docs/concepts/) | Architecture, data model, clustering, consistency |
| [Operations](docs/operations/) | Memory tuning, metrics, updates, troubleshooting |
| [Integration](docs/integration/) | Valkey API, producer specification, client guide |
| [Development](docs/development/) | Testing and benchmarking |
| [Specs](docs/specs/) | Subsystem specifications |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development workflow and guidelines.

## License

brr is licensed under the [Apache License, Version 2.0](LICENSE).
