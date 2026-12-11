# brr-testgen

Test data generator for BRR end-to-end testing. Generates SST files and manifests
without requiring Spark, useful for Docker/CI tests and local development.

## Usage

```bash
# Basic usage - single shard, 1000 keys
brr-testgen --output-dir ./test-data --keyspace users

# Multiple shards
brr-testgen --output-dir ./test-data --keyspace products --num-shards 4

# Custom key count and version
brr-testgen -o ./test-data -n orders -k 5000 -v "2024-01-15T10:00:00Z"

# With delta files
brr-testgen -o ./test-data -n inventory --with-delta --delta-version "v1-delta-1"

# Reproducible output with specific seed
brr-testgen -o ./test-data -n config --seed 12345
```

## Options

| Option | Short | Default | Description |
|--------|-------|---------|-------------|
| `--output-dir` | `-o` | required | Output directory for generated files |
| `--keyspace` | `-n` | required | Keyspace name |
| `--num-keys` | `-k` | 1000 | Number of keys per shard |
| `--num-shards` | `-s` | 1 | Number of shards (splits 16384 slots) |
| `--version` | `-v` | "v1" | Version string for base manifest |
| `--seed` | | 42 | Random seed for deterministic output |
| `--with-delta` | | false | Generate delta files |
| `--delta-version` | | "v1-delta" | Version for delta files |
| `--num-delta-keys` | | 100 | Number of keys in delta |

## Output Structure

```
output-dir/
├── manifests/
│   └── <keyspace>.json      # V2 per-keyspace manifest
└── <keyspace>/
    ├── 0/
    │   ├── base/
    │   │   └── base.sst      # Base SST file
    │   └── delta/            # Only with --with-delta
    │       └── delta.sst
    └── 1/
        └── ...
```

## Manifest Format

Generates V2 per-keyspace manifests:

```json
{
  "keyspace": "users",
  "remove": false,
  "shards": {
    "0": {
      "node_id": "node-0",
      "slots": [0, 8191],
      "base": {
        "version": "2024-01-15",
        "files": [
          {
            "path": "file:///path/to/base.sst",
            "checksum": "sha256:...",
            "size_bytes": 12345
          }
        ]
      },
      "delta": null
    }
  }
}
```

## Key Generation

Keys are generated with the format `{keyspace}:key:{index}` and filtered by
hash slot to ensure proper shard assignment. The hash slot computation uses
Valkey-compatible CRC16-CCITT, matching brr-core.

## Determinism

Output is deterministic given the same seed. This allows reproducible tests
and debugging.
