# Crate Structure

| Crate | Purpose |
|-------|---------|
| `brr-server` | `brr` binary, compio TCP data plane, HTTP status server, topology and lifecycle |
| `brr-storage` | Manifests, downloads, reconciliation, keyspace snapshots, access facades, slot-group assignment |
| `brr-sstdb` | Read-only multi-file SST snapshots, indices, per-thread read handles, optional block cache |
| `brr-sstfile` | Single-file SST parsing, checksum verification, decompression, block readers |
| `brr-protocol` | RESP2/RESP3 parsing and serialization, command parsing, hash-slot computation |
| `brr-metrics` | Metric catalog, per-worker aggregation, Prometheus and DogStatsD export |
| `brr-testgen` | Test data generator (SST files and manifests) |
| `brr-valkey-loader` | Load test data into Valkey for benchmarking |
| `brr-testutil` | Shared test fixtures and SST building utilities |
| `brr-integration-tests` | End-to-end cluster tests against S3 on bare-metal and Kubernetes backends ([Testing](testing.md)) |
