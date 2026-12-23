# Why brr?

Serve terabytes of batch-computed data with Valkey-compatible reads at a fraction of the cost of managed caches. brr trades write support for radical efficiency — pushing data preparation offline so the serving layer stays fast, simple, and cheap.

## The problem

Managed Valkey is priced per GB of RAM. When your dataset grows beyond a few hundred gigabytes, the cost curve becomes punishing — even when the data is batch-computed and read-only. You're paying for write infrastructure you never use.

Typical larger-than-memory key-value stores suffer from write amplification and performance degradation when batch-loading large amounts of data, requiring careful balancing of ingest speed against read latency.

## The approach

brr serves data directly from NVMe-backed SST files using RESP for read commands. Your batch pipeline (Spark, Airflow, etc.) produces data offline, publishes it to S3, and brr nodes pick it up automatically. No write path, no replication lag, no cache invalidation — just fast reads.

## Cost comparison

Per-node comparison on equivalent vCPU count:

|  | BRR (i8g.xlarge) | EC2 + Valkey (r6g.xlarge) | ElastiCache (cache.r6g.xlarge) |
|---|---|---|---|
| vCPUs | 4 | 4 | 4 |
| Memory | 32 GB | 32 GB | 26.32 GB |
| Storage per node | ~750 GB (NVMe) | ~20 GB (RAM) | ~20 GB (RAM) |
| QPS per node | ~150K (all disk) / ~500K (cache hits) | ~500K | ~500K |
| Cost per node/mo | ~$250 | ~$147 | ~$240 |
| **Cost per GB/mo** | **$0.33** | **$7.35** | **$12.00** |

brr is **22× cheaper per GB** than self-managed Valkey on EC2 and **36× cheaper** than ElastiCache — at comparable per-node cost and vCPU count.

## Latency comparison

brr vs Valkey 9.2 and Kvrocks 2.17 on identical hardware (i8g.2xlarge nodes, each server pinned to 6 vCPU; 12.5M keys, 1 KiB values), uniform random GETs.

*Fixed load: 32 connections × pipeline 10 (320 requests in flight). This compares latency at equal load; it does not measure peak throughput.*

|  | Valkey (in-memory) | brr (page cache) | Kvrocks (block cache) | brr (`O_DIRECT`, NVMe) |
|---|---|---|---|---|
| Throughput | 923K ops/s | 888K ops/s | 551K ops/s | 311K ops/s |
| p50 latency | 0.34 ms | 0.35 ms | 0.57 ms | 1.05 ms |
| p99 latency | 0.57 ms | 0.61 ms | 0.94 ms | 1.46 ms |
| p99.9 latency | 0.69 ms | 0.75 ms | 1.15 ms | 1.71 ms |
| p99.99 latency | 0.84 ms | 0.97 ms | 3.10 ms | 3.12 ms |

![GET latency by percentile for Valkey, brr with page cache, Kvrocks, and brr with O_DIRECT](/benchmarks/2026-12/get-latency-percentiles.svg)

When the working set fits in memory, brr's latency tracks Valkey's within 0.06 ms through p99.9; Kvrocks, also serving from memory, reaches 1.15 ms at p99.9 and 3.10 ms at p99.99, where brr stays under 1 ms. When every read goes to disk (`O_DIRECT`), brr saturates the node's NVMe throughput at 311K ops/s with sub-2 ms p99.9 — and the dataset no longer has to fit in RAM. See [Benchmarking](/development/benchmarking#latest-results-november-2026) for the full methodology.

The figures above are illustrative workload measurements and cost estimates,
not implementation guarantees or current pricing. See [Benchmarking](/development/benchmarking)
for the harness used to measure your own workload.

## What brr does

- **Valkey-compatible reads** — GET, MGET, EXISTS, and cluster discovery. Drop-in for read workloads.
- **Low-latency reads** — latency depends on the read mode, cache residency, payload, and offered load; see the benchmark results above.
- **Zero-downtime updates** — Continue serving during refreshes; cold replacement data and shared resource usage can affect latency.
- **Horizontal scaling** — Standard Valkey cluster topology. Add shards or replicas as needed.

## What brr does not do

brr is deliberately limited. Understanding these tradeoffs helps you decide if it's the right fit:

- **No writes** — All data comes from offline batch pipelines. There is no SET, no DEL, no write path.
- **No pub/sub** — No SUBSCRIBE, PUBLISH, or keyspace notifications.
- **No transactions** — No MULTI/EXEC. Each command is independent.
- **No strong consistency** — During updates, different keys may briefly reflect different snapshot versions. See [Consistency](/concepts/consistency) for details.

## Next steps

- [Quickstart](/getting-started/quickstart) — Run brr locally in under 5 minutes
- [Architecture](/concepts/architecture) — How the system works end-to-end
- [Producer Guide](/integration/producer) — Generate data for brr from your batch pipeline
